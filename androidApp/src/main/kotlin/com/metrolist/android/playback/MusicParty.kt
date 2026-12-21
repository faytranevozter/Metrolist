package com.metrolist.android.playback

import com.metrolist.android.deviceconnect.AndroidDeviceConnect
import com.metrolist.android.listentogether.AndroidListenTogetherManager
import com.metrolist.shared.generated.resources.Res
import com.metrolist.shared.generated.resources.ytparty_busy
import com.metrolist.shared.generated.resources.ytparty_conflict
import com.metrolist.shared.generated.resources.ytparty_connected
import com.metrolist.shared.generated.resources.ytparty_connecting
import com.metrolist.shared.generated.resources.ytparty_failed
import com.metrolist.shared.generated.resources.ytparty_track_error
import com.metrolist.shared.model.MUSIC_VIDEO_TYPE_OMV
import com.metrolist.shared.model.SongItem
import com.metrolist.shared.model.isNonMusicalVideo
import com.metrolist.shared.model.isPodcast
import com.metrolist.shared.settings.Settings
import com.metrolist.shared.state.GlobalYouTubeRepository
import io.socket.client.Ack
import io.socket.client.IO
import io.socket.client.Socket
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withTimeoutOrNull
import org.jetbrains.compose.resources.StringResource
import org.json.JSONArray
import org.json.JSONObject
import java.net.URI
import java.util.UUID

private val videoIdPattern = Regex("[a-zA-Z0-9_-]{11}")

internal object MusicParty {
    const val DEFAULT_SERVER = "https://music.ytparty.my.id"
    val active = MutableStateFlow(false)
    val message = MutableStateFlow<StringResource?>(null)
    private var session: PartySession? = null

    fun join(
        player: PlayerConnection,
        room: String,
        server: String,
        title: String,
    ) {
        if (session != null || room.isBlank()) return
        val socket =
            runCatching {
                val uri = URI(server)
                require(uri.host != null && uri.userInfo == null && uri.fragment == null && uri.query == null)
                require(uri.scheme == "https" || (uri.scheme == "http" && uri.host in setOf("localhost", "127.0.0.1", "10.0.2.2")))
                IO.socket(uri, IO.Options().apply { forceNew = true })
            }.getOrNull()
        if (socket == null) {
            message.value = Res.string.ytparty_failed
            return
        }
        val fingerprint =
            Settings.shared.musicPartyDevice.ifBlank {
                UUID.randomUUID().toString().also { Settings.shared.musicPartyDevice = it }
            }
        val next = PartySession(player, socket, room, fingerprint, title)
        session = next
        active.value = true
        next.start()
    }

    fun leave(reason: StringResource? = null) {
        val previous = session ?: return
        session = null
        previous.close()
        message.value = reason
        active.value = false
    }
}

private class PartySession(
    private val player: PlayerConnection,
    private val socket: Socket,
    private val room: String,
    private val device: String,
    private val title: String,
) {
    private val scope = CoroutineScope(Job() + Dispatchers.Main.immediate)
    private val reports = PartyReports(player, socket, room)
    private var admission: Job? = null
    private var timeout: Job? = null
    private var initialized = false
    private var unmutedVolume: Float? = null
    private val commands = Mutex()
    private var autoplayIds = emptySet<String>()
    private var refreshing = false

    private fun conflict() =
        AndroidListenTogetherManager.currentManager?.hasActiveOrPendingRoom == true ||
            AndroidDeviceConnect.manager.remote.isActive || player.castState.value.isConnected

    private fun waiting() {
        admission?.cancel()
        admission = null
        reports.disconnected()
        MusicParty.message.value = Res.string.ytparty_connecting
        timeout?.cancel()
        timeout =
            scope.launch {
                delay(30_000)
                MusicParty.leave(Res.string.ytparty_failed)
            }
    }

    private fun listen(
        event: String,
        action: (Array<out Any>) -> Unit,
    ) {
        socket.on(event) { args -> scope.launch { action(args) } }
    }

    private fun enqueue(action: suspend () -> Unit) {
        val job = admission ?: return
        CoroutineScope(job + Dispatchers.Main.immediate).launch {
            try {
                commands.withLock {
                    if (conflict()) MusicParty.leave(Res.string.ytparty_conflict) else action()
                }
            } catch (cancelled: CancellationException) {
                throw cancelled
            } catch (_: Exception) {
                MusicParty.leave(Res.string.ytparty_failed)
            }
        }
    }

    fun start() {
        waiting()
        listen(Socket.EVENT_CONNECT) {
            socket.emit("join", JSONObject().put("id", room).put("fingerprint", device).put("browser", "Metrolist Android"))
        }
        listen(Socket.EVENT_DISCONNECT) { waiting() }
        listen("join-rejected") {
            val busy = (it.firstOrNull() as? JSONObject)?.optString("reason") == "room-busy"
            MusicParty.leave(if (busy) Res.string.ytparty_busy else Res.string.ytparty_failed)
        }
        listen("leave") { MusicParty.leave() }
        listen("joined") { args ->
            val queue = args.firstOrNull() as? JSONArray ?: return@listen
            if (admission != null || !socket.connected()) return@listen
            admission = Job(scope.coroutineContext[Job])
            reports.clockEnabled = (args.getOrNull(1) as? JSONObject)?.optBoolean("playbackClock") == true
            enqueue {
                val rows = List(queue.length()) { queue.getJSONObject(it) }
                val ids = rows.map { it.getString("url") }
                val songs = resolve(ids)
                if (songs.size != ids.size) {
                    MusicParty.leave(Res.string.ytparty_track_error)
                    return@enqueue
                }
                if (conflict() || !player.isConnected.value) {
                    MusicParty.leave(Res.string.ytparty_conflict)
                    return@enqueue
                }
                reports.requests.clear()
                autoplayIds = emptySet()
                rows.forEach { reports.requests[it.getString("url")] = it.getString("id") }
                val current = player.currentSong.value
                if (initialized && current != null) {
                    player.replaceUpcomingQueueFromRemote(songs.filterNot { it.id == current.id })
                } else {
                    player.resetPartyQueue(songs, title)
                }
                initialized = true
                timeout?.cancel()
                MusicParty.message.value = Res.string.ytparty_connected
                reports.ready = true
            }
        }
        listen("playback-clock-enabled") { reports.clockEnabled = it.firstOrNull() == true }
        listen("get-player-queue") { (it.lastOrNull() as? Ack)?.call(reports.queue()) }
        listen("refresh-autoplay") { args ->
            val ack = args.lastOrNull() as? Ack ?: return@listen
            val job = admission
            val unavailable = JSONObject().put("status", "unavailable")
            if (job == null || !reports.ready || refreshing || conflict()) {
                ack.call(unavailable)
                return@listen
            }
            val source = player.currentSong.value
            val instance = player.playbackInstanceId()
            if (source == null || instance == null || !videoIdPattern.matches(source.id)) {
                ack.call(JSONObject().put("status", "no-current-song"))
                return@listen
            }
            scope.launch(job) {
                refreshing = true
                val result =
                    try {
                        withTimeoutOrNull(8_000) { refreshQueue(source, instance) }
                    } catch (_: Exception) {
                        null
                    } finally {
                        refreshing = false
                    }
                currentCoroutineContext().ensureActive()
                ack.call(result ?: unavailable)
            }
        }
        listen("get-player-related") { args ->
            val ack = args.lastOrNull() as? Ack ?: return@listen
            val source = args.firstOrNull() as? String
            val job = admission
            val instance = player.playbackInstanceId()
            val unavailable = JSONObject().put("status", "unavailable")
            if (job == null || source == null || !videoIdPattern.matches(source) || instance == null || !isCurrent(source, instance)) {
                ack.call(unavailable)
                return@listen
            }
            // Keep playback commands responsive and leave time for the gateway's five-second ack deadline.
            scope.launch(job) {
                val tracks =
                    try {
                        withTimeoutOrNull(4_000) { relatedTracks(source) }
                    } catch (_: Exception) {
                        null
                    }
                currentCoroutineContext().ensureActive()
                if (tracks != null && isCurrent(source, instance)) {
                    ack.call(JSONObject().put("status", "ok").put("tracks", tracks))
                } else {
                    ack.call(unavailable)
                }
            }
        }
        listen("addToQueue") { args ->
            val data = args.firstOrNull() as? JSONObject ?: return@listen
            enqueue { add(data) }
        }
        listen("play") { enqueue { play() } }
        listen("pause") { enqueue { player.setPlayingFromRemote(false) } }
        listen("next") { enqueue { player.skipToNextFromRemote() } }
        listen("prev") { enqueue { player.skipToPreviousFromRemote() } }
        listen("volumeUp") { enqueue { volume(player.volume.value + 0.05f) } }
        listen("volumeDown") { enqueue { volume(player.volume.value - 0.05f) } }
        listen("mute") { enqueue { mute() } }
        listen("unmute") { enqueue { unmutedVolume?.let { volume(it) } } }
        scope.launch {
            if (conflict()) return@launch MusicParty.leave(Res.string.ytparty_conflict)
            player.ensureConnected()
            if (withTimeoutOrNull(6_000) { player.isConnected.first { it } } != true) {
                return@launch MusicParty.leave(Res.string.ytparty_failed)
            }
            socket.connect()
            while (true) {
                if (conflict()) return@launch MusicParty.leave(Res.string.ytparty_conflict)
                if (!player.isConnected.value) return@launch MusicParty.leave(Res.string.ytparty_failed)
                if (reports.ready && socket.connected()) reports.tick()
                delay(500)
            }
        }
    }

    private fun isCurrent(
        source: String,
        instance: Long,
    ): Boolean =
        reports.ready && player.isConnected.value && player.currentSong.value?.id == source && player.playbackInstanceId() == instance

    private suspend fun refreshQueue(
        source: SongItem,
        instance: Long,
    ): JSONObject? {
        val repository = GlobalYouTubeRepository.instance
        val page = repository.startRadioQueue(source.id, classic = true)
        val continuation = page.continuation
        val songs =
            if (continuation != null && page.songs.none { it.id != source.id }) {
                repository.continueRadioQueue(continuation).songs
            } else {
                page.songs
            }
        currentCoroutineContext().ensureActive()
        if (!isCurrent(source.id, instance) || conflict()) return null

        // Read the queue after the lookup so requests received during refresh keep their order.
        val queue = player.currentQueueSnapshot()
        if (queue.displayedItems.getOrNull(queue.currentIndex)?.id != source.id) return null
        val requested = queue.displayedItems.drop(queue.currentIndex + 1).filter { it.id in reports.requests }
        val seen = requested.mapTo(mutableSetOf(source.id)) { it.id }
        val recommendations =
            songs.filter {
                !it.isUnavailable && !it.isNonMusicalVideo && !it.isPodcast && videoIdPattern.matches(it.id) && seen.add(it.id)
            }
        if (recommendations.isEmpty()) return null
        player.replaceUpcomingQueueFromRemote(requested + recommendations)
        autoplayIds = recommendations.mapTo(mutableSetOf()) { it.id }
        return JSONObject()
            .put("status", "ok")
            .put("videoId", source.id)
            .put("song", source.title.take(1000))
            .put("artist", source.artists.joinToString { it.name }.take(1000))
    }

    private suspend fun relatedTracks(source: String): JSONArray {
        val tracks = JSONArray()
        val seen = mutableSetOf(source)
        for (song in GlobalYouTubeRepository.instance.startRadio(source)) {
            if (song.musicVideoType != "MUSIC_VIDEO_TYPE_ATV" && song.musicVideoType != MUSIC_VIDEO_TYPE_OMV) continue
            val title = song.title.trim().take(300)
            if (title.isEmpty() || !videoIdPattern.matches(song.id) || !seen.add(song.id)) continue
            tracks.put(
                JSONObject()
                    .put("videoId", song.id)
                    .put("title", title)
                    .put(
                        "artist",
                        song.artists
                            .joinToString { it.name }
                            .trim()
                            .take(300),
                    ).put("musicVideoType", song.musicVideoType),
            )
            if (tracks.length() == 5) break
        }
        return tracks
    }

    private suspend fun resolve(ids: List<String>): List<SongItem> {
        if (ids.isEmpty()) return emptyList()
        require(ids.size <= 10000 && ids.all(videoIdPattern::matches))
        val found = withTimeoutOrNull(15_000) { GlobalYouTubeRepository.instance.getSongsMetadata(ids) }.orEmpty()
        currentCoroutineContext().ensureActive()
        val byId = found.associateBy { it.id }
        return ids.mapNotNull { byId[it] }
    }

    private suspend fun add(data: JSONObject) {
        val id = data.getString("videoId")
        val request = data.optString("requestId").takeIf { it.isNotBlank() }
        if (request != null && reports.requests[id] == request) return
        val song = resolve(listOf(id)).singleOrNull()
        if (song == null) {
            // The metadata API also returns empty on network errors. Never delete the request on that evidence.
            MusicParty.leave(Res.string.ytparty_track_error)
            return
        }
        if (conflict()) return MusicParty.leave(Res.string.ytparty_conflict)
        if (request != null) reports.requests[id] = request
        val queue = player.currentQueueSnapshot()
        when {
            queue.displayedItems.isEmpty() -> {
                player.resetPartyQueue(listOf(song), title)
            }

            autoplayIds.isNotEmpty() && queue.currentIndex >= 0 -> {
                val upcoming = queue.displayedItems.drop(queue.currentIndex + 1).filterNot { it.id == id }
                val (autoplay, requested) = upcoming.partition { it.id in autoplayIds }
                val updated = if (data.optString("position") == "next") listOf(song) + requested else requested + song
                player.replaceUpcomingQueueFromRemote(updated + autoplay)
                autoplayIds = autoplayIds - id
            }

            data.optString("position") == "next" -> {
                player.playNext(song)
            }

            else -> {
                player.addToQueueFromRemote(song)
            }
        }
    }

    private suspend fun play() {
        val queue = player.currentQueueSnapshot()
        when {
            queue.displayedItems.isEmpty() -> {
                reports.notify("queue-empty")
            }

            player.playbackInstanceId() == null && !player.isPlaybackLoading.value -> {
                val loaded = player.playQueueFromRemote(queue.displayedItems, queue.currentIndex.coerceAtLeast(0), title, null) {}
                currentCoroutineContext().ensureActive()
                if (loaded == null) return MusicParty.leave(Res.string.ytparty_track_error)
                if (conflict()) return MusicParty.leave(Res.string.ytparty_conflict)
                player.setPlayingFromRemote(true)
            }

            else -> {
                player.setPlayingFromRemote(true)
            }
        }
    }

    private fun volume(value: Float) {
        unmutedVolume = null
        player.setVolumeFromRemote(value.coerceIn(0f, 1f))
    }

    private fun mute() {
        if (unmutedVolume == null) unmutedVolume = player.volume.value
        player.setVolumeFromRemote(0f)
    }

    fun close() {
        scope.cancel()
        if (socket.connected()) {
            reports.finish()
            socket.emit("leave", JSONObject().put("roomId", room).put("fingerprint", device))
        }
        socket.off()
        socket.disconnect()
        unmutedVolume?.let { player.setVolumeFromRemote(it) }
    }
}
