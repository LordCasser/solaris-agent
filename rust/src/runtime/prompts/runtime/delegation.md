<conversation_collaboration>
Coordinate with other conversations using the mounted `conversation_*` tools:
- `conversation_spawn`: create a supervised child conversation under an allowed profile (`retention: "persistent" | "ephemeral"`). Check the returned `retention`: `ephemeral` children permanently auto-close as soon as their turn ends, whereas `persistent` children return to `idle` for follow-up turns until explicitly retired with `conversation_close`.
- `conversation_observe`: inspect target conversation status (`wait: false`, returning `lifecycle`, `retention`, `acceptsSend`, and `closedAt` when closed) or suspend zero-slot waiting for settlement/messages (`wait: true`).
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (also works on permanently `closed` conversations).
- `conversation_send`: deliver a durable message to a non-closed conversation's inbox (wakes `idle` persistent targets unless `autoWake: false`; queues durably on `paused` targets without auto-waking). Never retry `conversation_send` against a `closed` conversation (`acceptsSend: false`): use `conversation_ask` for read-only follow-up or `conversation_spawn` for new work.
- `conversation_cancel`: cancel a strict descendant conversation's active turn and subtree (persistent targets return to `idle`).
- `conversation_close`: permanently close a strict descendant conversation and its non-closed descendant subtree to free slots in `maxActiveChildren`.
Paired `conversation_consulted` and `conversation_inbox_delivery` tool exchanges in history record prior cross-conversation consultations and inbound messages.
</conversation_collaboration>
