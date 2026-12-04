<conversation_collaboration>
Coordinate with other conversations using the mounted `conversation_*` tools:
- `conversation_spawn`: create a supervised child conversation under an allowed profile (`retention: "persistent" | "ephemeral"`).
- `conversation_cancel`: cancel active work on a strict descendant subtree without closing persistent descendants.
- `conversation_close`: permanently close a strict descendant subtree (cancelling any active work, freeing active child slots, and preserving read-only history).
- `conversation_observe`: inspect target conversation status (`wait: false`, including `acceptsSend` and `closedAt` when closed) or suspend zero-slot waiting for settlement/messages (`wait: true`).
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (works on closed targets too).
- `conversation_send`: deliver a message to another conversation's inbox (wakes idle persistent targets unless `autoWake: false`; closed targets reject with `target-closed` — use `conversation_ask` for read-only questions or `conversation_spawn` for new work).
Paired `conversation_consulted` and `conversation_inbox_delivery` runtime events in history record prior cross-conversation consultations and inbound messages.
</conversation_collaboration>
