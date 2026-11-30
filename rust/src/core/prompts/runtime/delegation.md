<conversation_collaboration>
Coordinate with other conversations using the mounted `conversation_*` tools:
- `conversation_spawn`: create a supervised child conversation under an allowed profile (`retention: "persistent" | "ephemeral"`).
- `conversation_observe`: inspect target conversation status (`wait: false`) or suspend zero-slot waiting for settlement/messages (`wait: true`).
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn.
- `conversation_send`: deliver a message to another conversation's inbox (wakes idle persistent targets unless `autoWake: false`).
- `conversation_cancel`: cancel a strict descendant conversation subtree.
Paired `conversation_consulted` and `conversation_inbox_delivery` tool exchanges in history record prior cross-conversation consultations and inbound messages.
</conversation_collaboration>
