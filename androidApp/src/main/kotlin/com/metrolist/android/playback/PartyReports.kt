package com.metrolist.android.playback

import android.os.SystemClock
import com.metrolist.shared.model.SongItem
import io.socket.client.Socket
import org.json.JSONArray
import org.json.JSONObject
import java.time.Instant
import java.util.UUID
import kotlin.math.roundToInt

private val SongItem.artistLabel get() = artists.joinToString { it.name }.take(1000)

internal class PartyReports(
    private val player: PlayerConnection,
    private val socket: Socket,
    private val room: String,
) {
    val requests = mutableMapOf<String, String>()
    var ready = false
    var clockEnabled = false
    private var lastState: String? = null
    private var generation = 0L
    private var current: Play? = null
    private var lastClock = 0L
    private var reconnecting = false

    private class Play(
        val song: SongItem,
        val instance: Long,
        val request: String?,
        var position: Long,
        var sample: Long,
    ) {
        val id = UUID.randomUUID().toString()
        val start = Instant.now().toString()
        var listened = 0L
        var checkpoint = sample
        var advancing = true
    }

    private fun payload() = JSONObject().put("roomId", room)

    fun notify(
        type: String,
        song: SongItem? = null,
    ) {
        val data = payload().put("type", type)
        if (song != null) data.put("song", song.title).put("artist", song.artistLabel)
        socket.emit("playback-notification", data)
    }

    fun queue(): JSONObject {
        if (!ready) return JSONObject().put("available", false)
        val snapshot = player.currentQueueSnapshot()
        val items = JSONArray()
        snapshot.displayedItems.forEachIndexed { index, song ->
            if (index >= snapshot.currentIndex && !song.isLocal) {
                items.put(
                    JSONObject()
                        .put("url", song.id)
                        .put("title", song.title.take(1000))
                        .put("artist", song.artistLabel)
                        .put("current", index == snapshot.currentIndex)
                        .put("durationSeconds", song.duration),
                )
            }
        }
        return JSONObject().put("available", true).put("items", items)
    }

    fun disconnected() {
        ready = false
        lastState = null
        reconnecting = true
    }

    fun finish(reason: String = "interrupted") {
        current?.let { report(it, "end", reason) }
        current = null
    }

    private fun report(
        play: Play,
        event: String,
        reason: String? = null,
    ) {
        val data =
            payload()
                .put("playbackId", play.id)
                .put("videoId", play.song.id)
                .put("title", play.song.title)
                .put("artist", play.song.artistLabel)
                .put("requestId", play.request)
                .put("source", if (play.request == null) "unknown" else "requested")
                .put("event", event)
                .put("startedAt", play.start)
                .put("listenedMs", play.listened)
        play.song.duration?.let { data.put("durationMs", it * 1000) }
        if (reason != null) data.put("endedAt", Instant.now().toString()).put("endReason", reason)
        socket.emit("playback-report", data)
    }

    fun tick() {
        val song = player.currentSong.value?.takeUnless { it.isLocal }
        val playing = player.isPlaying.value && song != null
        val position = player.currentPositionMs().coerceAtLeast(0)
        val instance = player.playbackInstanceId()
        val now = SystemClock.elapsedRealtime()
        val previous = current
        if (previous != null && (song?.id != previous.song.id || (instance != null && instance != previous.instance))) {
            val duration = previous.song.duration?.times(1000)
            finish(if (duration != null && previous.position >= duration - 1500) "completed" else "skipped")
        }
        if (playing && instance != null && current == null) {
            generation++
            val play = Play(song, instance, requests.remove(song.id), position, now)
            current = play
            socket.emit("started", payload().put("videoId", song.id).put("requestId", play.request))
            notify("now-playing", song)
            report(play, "start")
        }
        val state =
            when {
                song == null -> "standby"
                playing -> "playing"
                else -> "paused"
            }
        val volume = (player.volume.value * 100).roundToInt().coerceIn(0, 100)
        val data =
            payload()
                .put("state", state)
                .put("videoId", song?.id ?: JSONObject.NULL)
                .put("song", song?.title.orEmpty())
                .put("artist", song?.artistLabel.orEmpty())
                .put("volume", volume)
                .put("muted", volume == 0)
                .put("mix", false)
        val changed = data.toString() != lastState
        if (changed) {
            socket.emit("player-state", data)
            lastState = data.toString()
        }
        val play = current ?: return
        val delta = position - play.position
        val elapsed = now - play.sample
        if (!reconnecting && play.advancing && delta > 0 && delta <= elapsed * player.playbackSpeed() + 300) {
            play.listened += minOf(delta, elapsed)
        }
        if (play.advancing != playing && !reconnecting) notify(if (playing) "resumed" else "paused", play.song)
        play.advancing = playing
        play.position = position
        play.sample = now
        if (reconnecting || now - play.checkpoint >= 30_000 || (changed && !playing)) {
            report(play, "progress")
            play.checkpoint = now
        }
        reconnecting = false
        val duration = player.duration.value
        if (clockEnabled && duration > 0 && (changed || now - lastClock >= 2_000)) {
            val clock =
                JSONObject()
                    .put("videoId", play.song.id)
                    .put("generation", generation)
                    .put("positionMs", position.coerceAtMost(duration))
                    .put("durationMs", duration)
                    .put("rate", player.playbackSpeed().toDouble())
                    .put("advancing", playing)
            socket.emit("playback-clock", payload().put("clock", clock))
            lastClock = now
        }
    }
}
