# Solaris Agent for Python

English | [简体中文](README.zh-CN.md)

`solaris-agent` (import name `solaris_agent`, `2.0.0`) is the native Python asynchronous in-process SDK for the **Solaris Agent** runtime substrate. It targets **Python `>= 3.12`** with **`dependencies = []`** (standard library only in the core package).

Host applications declare their own model catalog, domain tools, `Agent Skills`, and `Profile` policies through the `solaris_agent` package root, then assemble any agent pattern (single-shot structured workers, interactive assistants, autonomous coding terminals, deterministic multi-stage pipelines, multi-specialist swarms, event-driven daemons, or human-in-the-loop approval flows) without embedding a web framework or IAM layer. See the [root README](../README.md) for architecture diagrams and domain fit, the [Kernel Reference Manual (v1.0.0)](../docs/manual/README.md) for layer-by-layer usage, [root OpenSpec](../openspec/README.md) for cross-language contracts, and [python/openspec/](openspec/README.md) for Python-specific implementation rules.

---

## Installation, Extras & Verification

```sh
pip install solaris-agent
# With default async HTTP/SSE transport and optional MCP support:
pip install "solaris-agent[aiohttp,mcp]"
```

- **Python**: `>= 3.12`.
- **Zero required core dependencies**: `pyproject.toml` declares `dependencies = []`; install optional extras only when needed:
  - `solaris-agent[aiohttp]`: default async HTTP/SSE transport with optional proxy support for calling remote model gateways.
  - `solaris-agent[mcp]`: stdio MCP dynamic tool sources (`define_mcp_tools`, `McpToolSource`).
  - `solaris-agent[dev]`: local test and packaging check tools.

```sh
cd python
.venv/bin/python -m pytest -q tests
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
uv lock --check
```

- `pytest -q tests`: runs unit, integration, 6-layer AST DAG guard, L1 zero-I/O guard, and real child-process `SIGKILL` crash-recovery tests.
- `scripts/check-package.py`: builds a wheel in an isolated temp directory, installs it into a fresh venv, and verifies public-root consumption, directory isolation, and frozen negative assertions (`--mcp` adds optional MCP verification).

---

## Deferred tools and skills (`tool-conversations@1.3.0`)

The runtime includes a bounded catalog of eligible deferred tools (single-line descriptions truncated to 256 UTF-8 bytes, falling back to greedy group counts within 6,144 UTF-8 bytes) when `tool_pool.discovery` is `"auto"`. When `"always"` is configured, `search_tools` and its constant guidance are available even while tools are still connecting.

`search_tools` uses a flat provider-compatible object schema. Use `search_tools({ query, group?, limit? })` to discover ranked matches and see `totalMatched` before pagination. A case-sensitive canonical name or an unambiguous short name in the selected pool also admits that tool. Use `search_tools({ names })` to atomically admit an ordered batch of exact canonical names. The receipt's `admitted` array records the selection, and the next model request includes the selected schemas. `search_skills` ranks the allowed on-demand catalog before pagination and returns skill IDs for `load_skill`.

See the [discovery and admission change](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/design.md).

---

## Quickstart

```python
import asyncio
import os
from solaris_agent import create_agent_server, define_profile, define_tool


async def main() -> None:
    lookup_status = define_tool(
        name="lookup_status",
        description="Check health status of a target service",
        parameters={
            "type": "object",
            "properties": {"service": {"type": "string"}},
            "required": ["service"],
        },
        execute=lambda args, _ctx: {"service": args["service"], "healthy": True},
    )

    ops_profile = define_profile(
        id="ops-assistant",
        instructions="Verify service health before summarizing findings.",
        models={"default": "openai/gpt-4o", "allowed": ["openai/gpt-4o"]},
        tools=["lookup_status"],
        retention="persistent",
        completion={"mode": "open"},
    )

    server = create_agent_server(
        data_dir="./data/solaris",
        providers=[{
            "id": "openai",
            "type": "chat-completions",
            "baseUrl": "https://api.openai.com/v1",
            "auth": {"scheme": "bearer", "credentialRef": "OPENAI_API_KEY"},
            "models": [{"id": "gpt-4o", "contextTokens": 128_000, "maxOutputTokens": 16_384}],
        }],
        profiles=[ops_profile],
        registered_tools=[lookup_status],
        resolve_credential=lambda ref: os.environ.get(ref, ""),
    )

    session = await server.create_session(profile_id="ops-assistant")
    try:
        conv = session.conversations.get("main")
        assert conv is not None
        await conv.submit("Check the payment gateway health")
        await session.when_idle()
    finally:
        # close() releases in-process handles; persisted sessions remain openable via open_session()
        await session.close()
        await server.close()


asyncio.run(main())
```

---

## Runtime Capabilities (`2.0.0`)

- **Clean deterministic recall, projection-time `<unit_spine>`, & Schema v8**: Compacted history anchors render as XML-escaped `<compacted_context>` transient `role: "event"` messages with a proportionally capped (30% net savings, greedy 40%/60% head/tail sampling) `<unit_spine>` index of replaced leaf units (`u_<N>`). Layer 4a mounts constant `<recall_context>` guidance whenever compacted spans exist (omitted in `tools_mode="disabled"`). `recall_context` is a pure-local, zero-LLM-call, terminal self-capping 3-mode tool (Search with zero-regex codepoint tokenizer + 64-bit integer BM25F + anti-echo + watermark cursor `rc1.*`; Range across `u_<N>`/`c_<N>`/`summaryRanges` with `in_active_context` stubs and 4-rung escalation; MessageSlice sharing unified raw UTF-8 byte coordinates across inline content, `p1.` continuation artifacts, and offloaded `callId` `rawArguments`). `Profile.context.recall` accepts `maxPageBytes` (`[2_048, 65_536]`, default `16_384`) and `spineMaxBytes` (`[0, 8_192]`, default `2_048`), rejecting legacy `synthesis`. LLM sampling uses 4 purposes (`MODEL_ERROR_PURPOSES = ("turn", "sideband", "probe", "compaction")`).
- **Four-verb lifecycle & unified five-verb handle**: `close()` exists only on resource handles (`AgentServer`, `Session`, `SessionInspector`, `SkillLoader`, `VolumeLock`, `WatchStream`, `Journal`); neither `ConversationHandle` nor `ConversationRegistry` exposes `close()`. `cancel()` stops in-flight work while keeping `persistent` conversations open. `terminate()` (`conversations.terminate(conversation_id)` / `handle.terminate()` / builtin `conversation_terminate`) permanently ends a non-root subtree on the current branch through `<= 512 KiB` batched commits and a `subtree-close:<targetId>` barrier (root guarded with `409 cannot-close-root`), releasing `maxOpenChildren` slots. `delete_session()` removes idle persisted data. `ConversationHandle` exposes `submit`, `steer`, `interrupt`, `directive`, and `cancel`, paired with structured `configure()`, foreground-default `session.resume(conversation_id=None)`, single-lock atomic `session.resume_all()`, `post_to_inbox()`, and cancellation-safe `when_idle()` covering in-flight `sideband`, `probe`, and `compactor` tasks.
- **Private storage encapsulation & deep-copied read-only catalogs**: `Session._journal`, `Session._surface`, and `AgentServer._surface` are strictly private (no public `session.journal`, `session.records`, `session.surface`, or `server.surface`). Public read-only catalog properties (`providers`, `profiles`, `registered_tools`, `skills`) return callable-preserving deep copies so caller mutations cannot corrupt runtime state.
- **Three native protocols, unified model error handling, live fallback & Layers 1-5**: Built-in `chat-completions`, stateless `openai-responses` (`store: False`), and `anthropic-messages`, with per-model transport overrides (`resolve_effective_provider`), optional proxy via `DefaultProtocol` / `ProxyConfig`, `modelRetry`, SSE `provider_protocol_error` transient classification, zero-barrier bounded `UpstreamRawError` (`ModelError.raw`), server-level synchronous `model_error_policy` (`"default"` or callback returning `ModelErrorDecision` / `dict` under unbypassable safety ceilings across all 4 sampling purposes), closed 16-member `INVALID_STREAM_REASONS`, and protocol-aware L2 `llm/estimate.py`. Includes `O(1)` cached `server.model_defaults()` (with `fallbackEffort`), open `binding_fallback` (`'fallback'` / `'strict'` / callback), atomic `server.update_surface(...)`, in-memory `SkillLoader` (zero `.skill-blobs/` or `skills.json` side files), `SESSION_SCHEMA_VERSION = 8` + `INDEX_VERSION = 10` (with unified Schema v8 `CompactionView` list `unitRanges`/`summaryRanges` and `O(turn delegations)` `active_delegations_by_turn` index), `implementationHash` v8 (`delegation.maxOpenChildren`), 12 native `role: "event"` kinds, 8 built-in collaboration tools with decoupled `delegation:<callRef>` waits, closed-unit compaction (L4 calibration decoupled from L2 storage), durable HITL `session.interactions`, bounded `WatchStream` (`session-service@1.2.0`: 19-discriminant `include_types`/`exclude_types` filtering, opt-in lossless causal-barrier `coalesce_deltas`, two-level `WatchServerOptions` / `WatchOptions` bounded queue config, `ConversationHandle.watch`, and lock-free `active_type_mask` fast-path), `usage-statistics@1.0.0`, and lock-free `inspect_session`.

---

## Public Exports (`solaris_agent/__init__.py`)

| Category | Key Exported Symbols | Role |
| --- | --- | --- |
| **Server & Protocol** | `create_agent_server`, `AgentServer`, `StorageOptions`, `WatchServerOptions`, `DefaultProtocol`, `ProxyConfig`, `SpawnResolution`, `INHERIT_METADATA`, `DEFAULT_BINDING_FALLBACK`, `BindingFallback*`, `DEFAULT_MODEL_ERROR_POLICY`, `DefaultModelErrorDecision`, `ModelErrorDecision`, `ModelErrorSnapshot`, `ModelErrorContext`, `ModelErrorPolicy*`, `ModelProtocol`, `__version__` | Validates/freezes config (including bounded `watch` defaults and synchronous `model_error_policy`), manages dual-scope OS exclusive locks (`.lock`); provides `model_defaults()`, isolated read-only catalog properties, `update_surface`, `list_tools`/`list_skills`, non-blocking `create_session`/`open_session`/`fork_session`/`delete_session`, `list_session_summaries`, and lock-free `inspect_session`. |
| **Agent Skills** | `SkillLoader`, `create_skill_loader`, `SkillLoaderOptions`, `SkillLoaderWatchOptions`, `SkillSurfaceSink`, `discover_skills`, `parse_skill_dir`, `parse_skill_markdown`, `is_valid_skill_id`, `is_valid_skill_pattern`, `match_skill_pattern` | In-memory `SkillLoader` with zero-dependency debounced watching and singleflight reload, plus standard-library `agentskills.io` parsers. |
| **Declarations & Constants** | `define_profile`, `define_tool`, `define_mcp_tools`, `McpToolSource`, `resolve_effective_provider`, `resolve_single_tool_output_limit`, `resolve_tool_output_limit`, `REASONING_EFFORTS`, `RESERVED_TOOL_NAMES`, `LAYER7_NOTICE_NAMES`, `RUNTIME_EVENT_KINDS`, `PERSISTENT_RUNTIME_EVENT_KINDS`, `TRANSIENT_RUNTIME_EVENT_KINDS`, `SESSION_SCHEMA_VERSION`, `MODEL_ERROR_PURPOSES`, `DEFAULT_RECALL_MAX_PAGE_BYTES`, `MIN_RECALL_MAX_PAGE_BYTES`, `MAX_RECALL_MAX_PAGE_BYTES`, `DEFAULT_RECALL_SPINE_MAX_BYTES`, `MAX_RECALL_SPINE_MAX_BYTES`, `MAX_PARTIAL_OUTPUT_TEXT_BYTES`, `MAX_PARTIAL_OUTPUT_REASONING_BYTES`, `MAX_PARTIAL_OUTPUT_BLOCKS`, `intersect_group_patterns` | Declares `ProfileDefinition` (including `maxOpenChildren` / `max_open_children` and `context.recall`), domain tools, dynamic tool groups, recall pagination & `<unit_spine>` bounds, cancelled-turn bounded `partialOutput` constants (`64 KiB` text / `32 KiB` reasoning / `64` blocks), and optional stdio MCP sources. |
| **Session & Observation** | `Session`, `SessionInspector`, `ConversationHandle`, `ConversationRegistry`, `InteractionChannel`, `SidebandCommit`, `WatchStream`, `WatchOptions`, `WATCH_EVENT_TYPES`, `DEFAULT_WATCH_QUEUE_*` / `MIN_WATCH_QUEUE_*` / `MAX_CONFIGURED_WATCH_QUEUE_*` | Multi-conversation control (5 verbs + `terminate` + `configure` + `post_to_inbox` + `resume`/`resume_all` + `when_idle`), sideband/compaction, durable HITL queue, filtered & coalescing bounded `WatchStream` (`Session.watch` / `ConversationHandle.watch`), and read-only trajectory APIs (`branches`, `turns`, `messages_page`, `message_summaries`, `tool_facts`, `tool_facts_by_refs`, `artifact_source`, `read_artifact`). |
| **Errors & Clock** | `ServiceError`, `ModelError`, `UpstreamRawError`, `SystemClock`, `clock`, `use_clock` | Structured error contract (including bounded read-only `UpstreamRawError` on `ModelError.raw`) and injectable deterministic UTC clock. |

---

## Six-Layer Acyclic Source Architecture

Source code lives under [src/solaris_agent/](src/solaris_agent/README.md) in a strict 6-layer DAG enforced by automated AST static guards (`138` modules, `0` upward imports, `0` SCCs, `0` disk/network/subprocess I/O in L1):

| Layer | Modules | Responsibilities |
| --- | --- | --- |
| **L0** | `errors.py`, [util/](src/solaris_agent/util/README.md) | Error hierarchy, error codes, canonical JSON, injectable clock, pure helpers. |
| **L1** | [definitions/](src/solaris_agent/definitions/README.md), [records/](src/solaris_agent/records/README.md) | Pure declarative models and Schema v8 orthogonal persistent records including XML `<compacted_context>` + `<unit_spine>` formatting (zero I/O). |
| **L2** | [storage/](src/solaris_agent/storage/README.md), [llm/](src/solaris_agent/llm/README.md) | Dual-scope locks, lazy `Journal`, v10 derived index, `fork` (no business calibration policy); decoupled `sse` / `usage` / `projection` / `wire` / 3 protocols -> `estimate.py`. |
| **L3** | [surface/](src/solaris_agent/surface/README.md) | Immutable `HostSurfaceSnapshot`, `model_defaults()`, `binding_fallback`, `SkillLoader`, `ToolPool`, `implementationHash` v8 (`delegation.maxOpenChildren`). |
| **L4** | [runtime/](src/solaris_agent/runtime/README.md) | Prompts, tool gate (`mcp_client.py`, `mcp_tool.py`, `image_artifact.py`), 5-lane scheduler, `model_error_policy.py` (4 purposes), 8-layer context & L4 calibration/compaction + pure-local 3-mode `recall.py`, sideband, 8 collaboration tools, 11-phase `ReActLoop`, two-phase recovery. |
| **L5** | [observation/](src/solaris_agent/observation/README.md) -> [session/](src/solaris_agent/session/README.md) -> [server/](src/solaris_agent/server/README.md) | Read-only trajectory/usage & decoupled bounded `WatchStream` (`WatchHub`, 19-type filter, `coalesce_deltas`); private `_journal` session control plane; `AgentServer` host & atomic hot updates. |

Supporting directories:
- [openspec/](openspec/README.md): Python native implementation spec and language-specific records.
- [examples/](examples/README.md): Standard-library minimal HTTP/SSE reference delivery layer.
- [scripts/](scripts/README.md): Out-of-tree wheel build and isolated venv consumption verification scripts.
- [tests/](tests/README.md): Unit, integration, AST DAG guard, and real `SIGKILL` recovery tests.

---

## Versioning & License

- **Version**: `2.0.0` (SemVer compatibility policy and release history live in [root README](../README.md#versioning-and-compatibility) and [CHANGELOG.md](../CHANGELOG.md)).
- **License**: Apache License 2.0. See [LICENSE](LICENSE).
