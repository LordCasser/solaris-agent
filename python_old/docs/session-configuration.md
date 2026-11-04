# Session configuration

The Python SDK follows the shared [session-configuration contract](../../openspec/specs/session-configuration/spec.md). A channel may declare selectable conversation settings, limits, delegation bounds, and a knowledge directory with `configuration=`. The declaration only exposes the listed choices; it does not let callers set arbitrary channel fields or tool implementations. For workflow and loop channels, named execution data is supplied with `configurations=`. A configuration that omits `tools` inherits the channel tool cap when a conversation is created; an explicit list intersects that cap. A submitted configuration can narrow the effective list. Direct `request()` stays tool-free.

Read the public options and current explicit selections:

```python
configuration = await session.configuration()
```

Replace the selections that will apply to subsequently accepted inputs:

```python
configuration = await session.configure(
    values={
        "conversations": {"main": {"instructions": "review"}},
        "knowledge": ["software-engineer/architecture"],
    },
    branch_id=branch_id,
)
```

`values={}` restores the session defaults. On a branch-backed session, pass the current `branch_id`; a stale branch returns `409 stale-branch`. Undeclared or invalid selections return `400 invalid-configuration`. Configuration updates affect inputs accepted afterward. Each accepted input keeps its own frozen selection, including inputs already queued before a later update.

Instruction bodies and skill contents stay private. The API returns only option metadata and selected IDs. Knowledge discovery reads regular `SKILL.md` files below the configured root, ignores symbolic links, rejects a root-level `SKILL.md`, and names each skill by its relative directory path with `/` separators.

The server validates channel and provider declarations during startup. It scans and freezes skill files only when creating a new session. Existing sessions restore their saved skill catalog and selected text without reopening the source directory; a later new session reads the directory's then-current contents.

The matching HTTP resource is `GET` or `PUT /channels/:channel/sessions/:sessionId/configuration`. PUT accepts `values` and an optional `branchId`.
