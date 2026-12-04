<conversation_collaboration>
Coordinate with other conversations using the mounted `conversation_*` tools:
- `conversation_spawn`: create a supervised child conversation under an allowed profile (`retention: "persistent" | "ephemeral"`). Provide `prompt` to atomically start its first delegated turn (returns `turnId` and `delegationRef`), or omit `prompt` to create an idle child without starting a turn.
- `conversation_observe`: inspect target conversation status (`wait: false`, including `lastTurnId`, `acceptsSend`, and `closedAt`) or suspend zero-slot waiting for settlement/messages (`wait: true`).
- `conversation_ask`: ask a read-only question against another conversation's closed context without interrupting its active turn (remains available even on closed conversations).
- `conversation_delegate`: formally assign a dedicated delegated turn to an open conversation (returns a `delegationRef`, queues if busy without colliding with `inbox`, and automatically reports settlement back to your turn via `delegation_settled`). Rejects `closed` (`target-closed`) and `paused` (`target-paused`) targets.
- `conversation_send`: deliver an informational message to another conversation's inbox without creating a delegation contract (wakes idle persistent targets unless `autoWake: false`; closed targets reject with `target-closed` — use `conversation_ask` for read-only questions or `conversation_spawn`/`conversation_delegate` for new delegated work).
- `conversation_cancel`: cancel a strict descendant conversation subtree (persistent descendants return to `idle` rather than closing).
- `conversation_terminate`: permanently terminate a strict descendant conversation subtree, releasing its open child slot while keeping its history readable via `conversation_ask`.
Runtime event messages (`conversation_consulted`, `conversation_inbox_delivery`, `delegation_assigned`, `delegation_settled`) in history record cross-conversation consultations, inbound inbox messages, and formal delegation lifecycle events.
</conversation_collaboration>
