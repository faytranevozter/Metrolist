package com.metrolist.android.ui.screens.settings

import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.rememberScrollState
import androidx.compose.foundation.text.input.TextFieldLineLimits
import androidx.compose.foundation.text.input.TextFieldState
import androidx.compose.foundation.verticalScroll
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.ExperimentalMaterial3Api
import androidx.compose.material3.OutlinedSecureTextField
import androidx.compose.material3.OutlinedTextField
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.collectAsState
import androidx.compose.runtime.getValue
import androidx.compose.runtime.remember
import androidx.compose.ui.Modifier
import androidx.compose.ui.unit.dp
import com.metrolist.android.playback.MusicParty
import com.metrolist.android.playback.PlayerConnection
import com.metrolist.shared.generated.resources.Res
import com.metrolist.shared.generated.resources.ytparty_close
import com.metrolist.shared.generated.resources.ytparty_join
import com.metrolist.shared.generated.resources.ytparty_leave
import com.metrolist.shared.generated.resources.ytparty_room
import com.metrolist.shared.generated.resources.ytparty_server
import com.metrolist.shared.generated.resources.ytparty_title
import com.metrolist.shared.generated.resources.ytparty_warning
import org.jetbrains.compose.resources.stringResource

@OptIn(ExperimentalMaterial3Api::class)
@Composable
internal fun MusicPartyDialog(
    player: PlayerConnection,
    close: () -> Unit,
) {
    val room = remember { TextFieldState("") }
    val server = remember { TextFieldState(MusicParty.DEFAULT_SERVER) }
    val active by MusicParty.active.collectAsState()
    val message by MusicParty.message.collectAsState()
    val title = stringResource(Res.string.ytparty_title)
    AlertDialog(
        onDismissRequest = close,
        title = { Text(title) },
        text = {
            Column(Modifier.verticalScroll(rememberScrollState()), verticalArrangement = Arrangement.spacedBy(12.dp)) {
                message?.let { Text(stringResource(it)) }
                if (!active) {
                    Text(stringResource(Res.string.ytparty_warning))
                    OutlinedSecureTextField(
                        state = room,
                        label = { Text(stringResource(Res.string.ytparty_room)) },
                    )
                    OutlinedTextField(
                        state = server,
                        label = { Text(stringResource(Res.string.ytparty_server)) },
                        lineLimits = TextFieldLineLimits.SingleLine,
                    )
                }
            }
        },
        confirmButton = {
            if (active) {
                TextButton(onClick = { MusicParty.leave() }) { Text(stringResource(Res.string.ytparty_leave)) }
            } else {
                TextButton(
                    enabled = room.text.isNotBlank() && server.text.isNotBlank(),
                    onClick = { MusicParty.join(player, room.text.toString().trim(), server.text.toString().trim(), title) },
                ) { Text(stringResource(Res.string.ytparty_join)) }
            }
        },
        dismissButton = { TextButton(onClick = close) { Text(stringResource(Res.string.ytparty_close)) } },
    )
}
