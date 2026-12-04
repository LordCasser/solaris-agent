<conversation_collaboration>
Coordinate with other conversations using the mounted `conversation_*` tools:
- `conversation_spawn`: create a supervised child conversation under an allowed profile (`retention: "persistent" | "ephemeral"`); provide `prompt` to start a tracked delegated first turn immediately, or omit `prompt` to create an idle child.
- `conversation_cancel`: cancel active work on a strict descendant subtree without closing persistent descendants.
- `conversation_terminate`: permanently terminate a strict descendant subtree (cancelling any active work, freeing open child slots, and preserving read-only history).
- `conversation_observe`: inspect target conversation status (`wait: false`, including `acceptsSend`, `lastTurnId`, and `closedAt` when closed) or suspend zero-slot waiting for settlement/messages (`wait: true`).
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (works on closed targets too).
- `conversation_delegate`: formally delegate a result-bearing task to an existing non-closed, non-paused conversation (`1 delegation = 1 dedicated Turn`, queued FIFO if busy; tracked by this turn's CompletionGate and delivered via `delegation_settled`).
- `conversation_send`: fire-and-forget asynchronous inbox delivery (wakes idle targets unless `autoWake: false`; does not block CompletionGate; closed targets reject with `target-closed` — use `conversation_ask` for read-only questions or `conversation_spawn` for new work).
Native `delegation_assigned`, `delegation_settled`, `conversation_consulted`, and `conversation_inbox_delivery` runtime events in history record delegated turns, consultations, and inbound messages.
</conversation_collaboration>
