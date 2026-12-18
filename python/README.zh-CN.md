# Solaris Agent for Python

[English](README.md) | 简体中文

`solaris-agent`（Python 导入名 `solaris_agent`，`2.0.0`）是 **Solaris Agent** 通用 Agent 运行时底座的 **Python 原生异步进程内 SDK**，要求 **Python `>= 3.12`**，核心包 `dependencies = []`，仅依赖标准库。

业务应用通过 `solaris_agent` 公开根入口装配声明式 `Profile`、模型目录、领域工具与宿主回调，即可在进程内自由组合单次结构化生成、多轮交互助手、自主编码终端、确定性多阶段流水线、多专家蜂群、事件驱动守护或人机协同审批 Agent；SDK 不内置 Web 框架或业务 IAM。整体分层与架构图见 [根 README](../README.zh-CN.md)，逐层用法见 [内核参考手册（v1.0.0）](../docs/manual/README.md)，跨语言共同合同见 [根 OpenSpec](../openspec/README.md)，Python 原生实现约束见 [python/openspec/](openspec/README.md)。

---

## 安装、可选依赖与本地验证

```sh
pip install solaris-agent
# 按需启用默认异步 HTTP/SSE 传输与 MCP 客户端：
pip install "solaris-agent[aiohttp,mcp]"
```

- **Python 版本**：`>= 3.12`。
- **零必选核心依赖**：`pyproject.toml` 声明 `dependencies = []`；可选 extra 按需安装：
  - `solaris-agent[aiohttp]`：默认异步 HTTP/SSE 传输与可选代理，用于直连外部模型网关；
  - `solaris-agent[mcp]`：接入 stdio MCP 动态工具源（`define_mcp_tools` / `McpToolSource`）；
  - `solaris-agent[dev]`：本地测试与打包检查工具。

```sh
cd python
.venv/bin/python -m pytest -q tests
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
uv lock --check
```

- `pytest -q tests`：运行单元、集成、6 层 AST DAG 守卫、L1 零 I/O 守卫与真实子进程 `SIGKILL` 崩溃恢复测试。
- `scripts/check-package.py`：在隔离临时目录构建 wheel 并安装到干净虚拟环境，仅通过 `solaris_agent` 公开根入口执行端到端消费校验、目录隔离验证与冻结负向断言（`--mcp` 同步验证可选 MCP 扩展）。

---

## 延迟工具与技能（`tool-conversations@1.3.0`）

`tool_pool.discovery` 设为 `"auto"` 时，运行时投影当前可发现的有界延迟工具目录（单条描述折叠换行并截断至 256 UTF-8 字节，总目录超过 6,144 UTF-8 字节时降级为有界分组计数）。`"always"` 模式会从首轮起挂载 `search_tools` 和恒定引导，包括工具尚在连接的阶段。

`search_tools` 使用兼容主流 LLM Provider 的平铺对象 Schema：用 `search_tools({ query, group?, limit? })` 查看全量排序结果及分页前的 `totalMatched`；区分大小写的完整名称或筛选范围内唯一的 MCP 短名也会自动准入该工具；用 `search_tools({ names })` 按给定顺序原子选择一批完整名称。回执的 `admitted` 数组记录本次选择，已准入的工具 Schema 会在后续请求中挂载。`search_skills` 在分页前为允许的按需技能采用同一规则排序，返回供 `load_skill` 使用的 ID。

详见[工具发现与准入变更](../openspec/changes/archive/2026-12-12-separate-discovery-and-admission/design.md)。

---

## 快速上手

```python
import asyncio
import os
from solaris_agent import create_agent_server, define_profile, define_tool


async def main() -> None:
    lookup_status = define_tool(
        name="lookup_status",
        description="查询目标服务健康状态",
        parameters={
            "type": "object",
            "properties": {"service": {"type": "string"}},
            "required": ["service"],
        },
        execute=lambda args, _ctx: {"service": args["service"], "healthy": True},
    )

    ops_profile = define_profile(
        id="ops-assistant",
        instructions="先核实服务状态，再给出简明结论。",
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
        await conv.submit("检查支付网关当前健康状态")
        await session.when_idle()
    finally:
        # close() 仅释放进程内资源句柄，持久会话可随时通过 open_session() 重开
        await session.close()
        await server.close()


asyncio.run(main())
```

---

## 核心能力（`2.0.0`）

- **纯本地确定性历史召回、投影期 `<unit_spine>` 与 Schema v8**：已压缩锚点渲染为 XML 转义 `<compacted_context>` 瞬态 `role: "event"` 消息，并按净节省 30% 比例上限与 40%/60% 头尾贪心采样自动投影 `<unit_spine>` 索引（覆盖所有替换叶单元 `u_<N>`）；Layer 4a 在存在压缩跨度时恒定挂载 `<recall_context>` 指引（`tools_mode="disabled"` 时省略）。`recall_context` 升级为零 LLM 调用、终态自封顶 3 模式纯本地引擎（Search 零正则码点分词 + 64 位整数 BM25F + 防回声 + 水位游标 `rc1.*`；Range 支持 `u_<N>`/`c_<N>`/`summaryRanges`、`in_active_context` 桩与 4 阶降级安全阀；MessageSlice 在内联文本、`p1.` 续读产物与外置 `callId` `rawArguments` 上共享统一原生 UTF-8 字节坐标系）。`Profile.context.recall` 接受 `maxPageBytes`（`[2_048, 65_536]`，默认 `16_384`）与 `spineMaxBytes`（`[0, 8_192]`，默认 `2_048`），拒收已移除的 `synthesis`；LLM 采样用途收敛为 4 类（`MODEL_ERROR_PURPOSES = ("turn", "sideband", "probe", "compaction")`）。
- **四动词正交生命周期与统一五动词句柄**：`close()` 只保留在资源句柄（`AgentServer` / `Session` / `SessionInspector` / `SkillLoader` / `VolumeLock` / `WatchStream` / `Journal`），`ConversationHandle` 与 `ConversationRegistry` 不暴露 `close()`；`cancel()` 停止在途工作并保留 `persistent` 对话可用；`terminate()`（`conversations.terminate(conversation_id)` / `handle.terminate()` / 内置工具 `conversation_terminate`）经 `<= 512 KiB` 分批落盘与 `subtree-close:<targetId>` 屏障永久终结当前分支非根子树（根对话受 `409 cannot-close-root` 保护）并释放 `maxOpenChildren` 槽位；`delete_session()` 删除静止会话数据。`ConversationHandle` 暴露 `submit` / `steer` / `interrupt` / `directive` / `cancel`，配结构化 `configure()`、前台缺省 `session.resume(conversation_id=None)`、单锁原子 `session.resume_all()`、`post_to_inbox()` 及覆盖在途 `sideband`/`probe` 与 `compactor` 的 `when_idle()`（含 `asyncio.shield` 取消保护）。
- **私有存储封装与只读目录深拷贝隔离**：`Session._journal` / `Session._surface` 与 `AgentServer._surface` 完全私有化（无公有 `session.journal` / `session.records` / `session.surface` / `server.surface`），内部热路径零额外拷贝；公开只读目录属性（`providers` / `profiles` / `registered_tools` / `skills`）返回保留 callable 引用的深拷贝副本，外部原地修改不会污染运行时状态。
- **三协议、统一模型错误处理、实时回落与 Layers 1–5 能力**：内置 `chat-completions`、无状态 `openai-responses`（`store: False`）与 `anthropic-messages`，支持按模型覆写传输（`resolve_effective_provider`）、`DefaultProtocol` 可选代理（`ProxyConfig`）、`modelRetry`、SSE 结构化 `provider_protocol_error` 瞬态归类、零壁垒有界 `UpstreamRawError`（`ModelError.raw`）、服务端级同步 `model_error_policy`（`"default"` 或返回 `ModelErrorDecision`/`dict` 的同步回调，全 4 类采样用途受不可绕过硬上限约束）、封闭 16 枚举 `INVALID_STREAM_REASONS` 与协议感知 L2 `llm/estimate.py`。提供 O(1) 缓存 `server.model_defaults()`（含 `fallbackEffort`）、开放式 `binding_fallback`（`'fallback'` / `'strict'` / 回调）、活跃分支收窄 `server.update_surface(...)`、纯内存实时 `SkillLoader`（零 `.skill-blobs/` 与 `skills.json`）、`SESSION_SCHEMA_VERSION = 8` + `INDEX_VERSION = 10`（统一 Schema v8 列表 `unitRanges`/`summaryRanges` 与内存 `O(turn delegations)` `active_delegations_by_turn` 索引）、`implementationHash` v8（`delegation.maxOpenChildren`）、12 类原生 `role: "event"`、8 个内置协作工具与解耦 `delegation:<callRef>` 等待、闭合单元选择性压缩（L4 校准策略与 L2 存储彻底解耦）、持久化 HITL `session.interactions`、支持 19 类事件过滤、可选无损因果屏障 `coalesce_deltas` 与两级有界配置的 `WatchStream`（`session-service@1.2.0`，含 `ConversationHandle.watch` 与无锁 `active_type_mask` 快路径）、`usage-statistics@1.0.0` 及无锁只读 `inspect_session`。

---

## 公开导出入口（`solaris_agent/__init__.py`）

| 类别 | 核心导出符号 | 说明 |
| --- | --- | --- |
| **服务与协议** | `create_agent_server`、`AgentServer`、`StorageOptions`、`WatchServerOptions`、`DefaultProtocol`、`ProxyConfig`、`SpawnResolution`、`INHERIT_METADATA`、`DEFAULT_BINDING_FALLBACK`、`BindingFallback*`、`DEFAULT_MODEL_ERROR_POLICY`、`DefaultModelErrorDecision`、`ModelErrorDecision`、`ModelErrorSnapshot`、`ModelErrorContext`、`ModelErrorPolicy*`、`ModelProtocol`、`__version__` | 校验并冻结配置（含进程级有界 `watch` 默认参数与同步 `model_error_policy`）、管理双粒度 OS 排他锁（`.lock`）；提供 `model_defaults()`、深拷贝隔离只读目录属性、`update_surface`、`list_tools`/`list_skills`、非阻塞 `create_session`/`open_session`/`fork_session`/`delete_session`、容错 `list_session_summaries` 与无锁 `inspect_session`。 |
| **Agent Skills** | `SkillLoader`、`create_skill_loader`、`SkillLoaderOptions`、`SkillLoaderWatchOptions`、`SkillSurfaceSink`、`discover_skills`、`parse_skill_dir`、`parse_skill_markdown`、`is_valid_skill_id`、`is_valid_skill_pattern`、`match_skill_pattern` | 零依赖防抖监控与合并 singleflight 重载的内存 `SkillLoader`，及纯标准库 `agentskills.io` 解析发现工具。 |
| **声明与常量** | `define_profile`、`define_tool`、`define_mcp_tools`、`McpToolSource`、`resolve_effective_provider`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、`REASONING_EFFORTS`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`SESSION_SCHEMA_VERSION`、`MODEL_ERROR_PURPOSES`、`DEFAULT_RECALL_MAX_PAGE_BYTES`、`MIN_RECALL_MAX_PAGE_BYTES`、`MAX_RECALL_MAX_PAGE_BYTES`、`DEFAULT_RECALL_SPINE_MAX_BYTES`、`MAX_RECALL_SPINE_MAX_BYTES`、`MAX_PARTIAL_OUTPUT_TEXT_BYTES`、`MAX_PARTIAL_OUTPUT_REASONING_BYTES`、`MAX_PARTIAL_OUTPUT_BLOCKS`、`intersect_group_patterns` | 声明统一 `ProfileDefinition`（含 `maxOpenChildren` / `max_open_children` 与 `context.recall`）、领域工具、动态工具组、历史召回分页与 `<unit_spine>` 限幅常量、取消轮次有界 `partialOutput` 限幅常量（`64 KiB` text / `32 KiB` reasoning / `64` 块）与按需 stdio MCP 工具源。 |
| **会话与观测** | `Session`、`SessionInspector`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`SidebandCommit`、`WatchStream`、`WatchOptions`、`WATCH_EVENT_TYPES`、`DEFAULT_WATCH_QUEUE_*` / `MIN_WATCH_QUEUE_*` / `MAX_CONFIGURED_WATCH_QUEUE_*` | 多对话控制（5 动词 + `terminate` + `configure` + `post_to_inbox` + `resume`/`resume_all` + `when_idle`）、旁路与压缩、持久化 HITL 队列、支持 19 类过滤与无损 `delta` 合并的有界观察流（`Session.watch` / `ConversationHandle.watch`）及只读轨迹 API（`branches`/`turns`/`messages_page`/`message_summaries`/`tool_facts`/`tool_facts_by_refs`/`artifact_source`/`read_artifact`）。 |
| **错误与时钟** | `ServiceError`、`ModelError`、`UpstreamRawError`、`SystemClock`、`clock`、`use_clock` | 结构化错误契约（含 `ModelError.raw` 只读有界 `UpstreamRawError`）与可注入确定性 UTC 时钟。 |

---

## 源码 6 层无环架构与目录导航

源码位于 [src/solaris_agent/](src/solaris_agent/README.md)，按严格 6 层单向依赖组织（自动化 AST 静态测试守卫 `138` 模块 `0` 向上依赖、`0` SCC、L1 `0` 磁盘/网络/子进程 I/O）：

| 层级 | 模块目录 | 核心职责 |
| --- | --- | --- |
| **L0** | `errors.py`、[util/](src/solaris_agent/util/README.md) | 错误契约、错误码、规范 JSON、可注入时钟与纯工具函数。 |
| **L1** | [definitions/](src/solaris_agent/definitions/README.md)、[records/](src/solaris_agent/records/README.md) | 纯声明模型与 Schema v8 正交持久记录（含 12 类 `role: "event"`、XML `<compacted_context>` + `<unit_spine>`、`delegation:*` 与事件物化；零 I/O）。 |
| **L2** | [storage/](src/solaris_agent/storage/README.md)、[llm/](src/solaris_agent/llm/README.md) | 双粒度锁、惰性 `Journal`、v10 派生索引与 `fork`（零业务校准策略）；解耦式 `sse` / `usage` / `projection` / `wire` / 三内置协议 -> `estimate.py`。 |
| **L3** | [surface/](src/solaris_agent/surface/README.md) | 不可变 `HostSurfaceSnapshot`、`model_defaults()`、`binding_fallback`、`SkillLoader`、`ToolPool` 与 `implementationHash` v8（`delegation.maxOpenChildren`）。 |
| **L4** | [runtime/](src/solaris_agent/runtime/README.md) | 提示词、工具执行门（含 `mcp_client.py` / `mcp_tool.py` / `image_artifact.py`）、五车道调度、`model_error_policy.py`（4 用途）、8 层上下文与 L4 校准/压缩及纯本地 3 模式 `recall.py`、旁路、8 协作工具、11 相位 `ReActLoop` 与两阶段恢复。 |
| **L5** | [observation/](src/solaris_agent/observation/README.md) -> [session/](src/solaris_agent/session/README.md) -> [server/](src/solaris_agent/server/README.md) | 只读轨迹/用量与解耦有界 `WatchStream`（`WatchHub`、19 类过滤、`coalesce_deltas`）；私有 `_journal` 会话控制面；`AgentServer` 宿主与原子热更新。 |

辅助目录：
- [openspec/](openspec/README.md)：Python 原生实现规格与语言约束。
- [examples/](examples/README.md)：基于标准库的最小 HTTP/SSE 参考交付层示例。
- [scripts/](scripts/README.md)：源码外 wheel 打包与独立虚拟环境消费验证脚本。
- [tests/](tests/README.md)：单元、集成、AST DAG 守卫与真实子进程 `SIGKILL` 崩溃恢复测试。

---

## 版本与许可证

- **当前版本**：`2.0.0`（兼容政策见 [根 README](../README.zh-CN.md#版本与兼容性)，完整发布历史见 [CHANGELOG.md](../CHANGELOG.md)）。
- **许可证**：Apache License 2.0，详见 [LICENSE](LICENSE)。
