# Solaris Agent for Python

`solaris-agent`（Python 包 `solaris_agent`，**`1.0.0`**）是 Solaris Agent 通用 Agent 运行时底座的 **Python 原生异步进程内 SDK**（要求 **Python >= 3.12**，核心包 **`dependencies = []`** 零必选第三方依赖）。

作为通用 Agent 底座，本包不固化业务流程或通道类型，也不内置业务 IAM 鉴权或 Web 框架；业务应用通过 `solaris_agent` 公开根入口装配声明式 `Profile`、模型目录、领域工具与宿主回调，即可构建单次结构化生成、多轮交互助手、自主编码终端、确定性多阶段流水线、多专家委派蜂群、事件驱动守护或人机协同审批 Agent。完整理念与双视角分层架构见 [根 README](../README.md)，逐层权威用法见 [Kernel Reference Manual（v1.0.0）](../docs/manual/README.md)，跨语言共同合同见根 [OpenSpec](../openspec/README.md)，Python 原生实现约束见 [python/openspec/](openspec/README.md)。

---

## 运行环境、可选依赖与快速验证

- **Python 版本**：`>= 3.12`。
- **零核心强依赖**：`pyproject.toml` 核心 `dependencies = []`（仅依赖标准库）；按需安装可选 extra：
  - `solaris-agent[aiohttp]`：使用默认异步 HTTP/SSE 传输与可选代理直连外部大模型网关；
  - `solaris-agent[mcp]`：接入 stdio MCP 动态工具源（`define_mcp_tools` / `McpToolSource`）；
  - `solaris-agent[dev]`：本地测试与打包检查工具。

```sh
cd python
.venv/bin/python -m pytest -q tests
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
uv lock --check
```

- `pytest -q tests`：运行全量单元、集成、6 层 AST DAG 守卫、L1 零 I/O 守卫与真实子进程 `SIGKILL` 崩溃恢复测试套件。
- `scripts/check-package.py`：在隔离临时目录构建 wheel 并安装到干净虚拟环境，仅通过 `solaris_agent` 公开根入口执行端到端消费校验、目录隔离验证与负向零旧名别名检查（`--mcp` 同步验证可选 MCP 扩展）。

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
        instructions="你是一位严谨的运维助手，先核实状态再给结论。",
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
        # close() 仅释放进程内资源句柄，持久化会话可随时 open_session() 重开
        await session.close()
        await server.close()


asyncio.run(main())
```

---

## 核心能力与 1.0.0 稳定契约

1. **四动词正交生命周期与统一五动词句柄**：
   - `close()` 仅保留在资源句柄（`AgentServer` / `Session` / `SessionInspector` / `SkillLoader` / `VolumeLock` / `WatchStream` / `Journal` 等），`ConversationHandle` 与 `ConversationRegistry` 不暴露 `close()`；
   - `cancel()` 仅停止在途工作（`persistent` 对话保留可用）；
   - `conversations.terminate(conversation_id)` / `handle.terminate()` / 内置工具 `conversation_terminate` 经 `<= 512 KiB` 分批落盘与 `subtree-close:<targetId>` 持久意图屏障永久终结当前分支非根子树（根对话受 `409 cannot-close-root` 保护）并释放 `maxOpenChildren` 槽位；
   - `delete_session()` 删除静止会话持久数据。
   - `ConversationHandle` 统一暴露 5 动词：`submit` / `steer` / `interrupt` / `directive` / `cancel`，另配结构化回执 `configure()`（`{"conversation", "applied", "model", ...}`）、位置或关键字前台缺省 `session.resume(conversation_id=None)`、单锁整批原子 `session.resume_all()`、宿主收件箱投递 `post_to_inbox()` 及覆盖在途 `sideband`/`probe` 与 `compactor` 的 `when_idle()`（含 `asyncio.shield` 取消保护与并发 `session.close()` 干净唤醒）。
2. **私有存储封装与只读目录深拷贝隔离**：
   - `Session._journal` / `Session._surface` 与 `AgentServer._surface` 完全私有化（无公有 `session.journal` / `session.records` / `session.surface` / `server.surface`），内部热路径直读零额外拷贝；
   - 公开只读目录属性（`providers` / `profiles` / `registered_tools` / `skills`）统一返回保留 callable 引用的深拷贝副本，外部原地修改无法污染运行时状态。
3. **原生三协议、实时默认回落与 Layers 1–5 完整能力**：
   - 内置 `chat-completions`、无状态 `openai-responses`（`store: False`）与 `anthropic-messages`，支持单逻辑 Provider 多协议模型覆写（`resolve_effective_provider`）、`DefaultProtocol` 可选代理（`ProxyConfig`）、步内退避重试 `modelRetry`、封闭 16 枚举无散文 `INVALID_STREAM_REASONS` 与协议感知 L2 `llm/estimate.py`。
   - O(1) 缓存 `server.model_defaults()`（暴露 `fallbackEffort`）、开放式 `binding_fallback`（`'fallback'` / `'strict'` / 回调）、活跃分支收窄 `server.update_surface(...)`、纯内存实时 `SkillLoader`（零 `.skill-blobs/` 与 `skills.json`）、`SESSION_SCHEMA_VERSION = 7` + `INDEX_VERSION = 9`（含内存 O(turn delegations) `active_delegations_by_turn` 索引）、12 类原生 `role: "event"`、8 个内置协作工具与解耦委派专属轮（`delegation:<callRef>`）、闭合单元选择性压缩（L4 校准策略与 L2 存储彻底解耦）、持久化 HITL `session.interactions`、18 事件有界 `WatchStream`、`usage-statistics@1.0.0` 及无锁只读 `inspect_session`。

---

## 公开导出入口（`solaris_agent/__init__.py`）

| 类别 | 核心导出符号 | 说明 |
|---|---|---|
| **服务与协议入口** | `create_agent_server`、`AgentServer`、`StorageOptions`、`DefaultProtocol`、`ProxyConfig`、`SpawnResolution`、`INHERIT_METADATA`、`DEFAULT_BINDING_FALLBACK`、`BindingFallback*`、`__version__` | 校验并冻结配置、管理双粒度 OS 排他锁（`.lock`）；提供 `model_defaults()`、深拷贝隔离只读目录属性、`update_surface`、`list_tools`/`list_skills`、非阻塞 `create_session`/`open_session`/`fork_session`/`delete_session`、容错 `list_session_summaries` 与无锁 `inspect_session` |
| **Agent Skills 加载器** | `SkillLoader`、`create_skill_loader`、`SkillLoaderOptions`、`SkillLoaderWatchOptions`、`SkillSurfaceSink`、`discover_skills`、`parse_skill_dir`、`parse_skill_markdown`、`is_valid_skill_id`、`is_valid_skill_pattern`、`match_skill_pattern` | 零依赖防抖监控与合并单飞重载的统一内存 `SkillLoader` 及纯标准库 `agentskills.io` 解析与发现工具 |
| **声明工厂与常量** | `define_profile`、`define_tool`、`define_mcp_tools`、`McpToolSource`、`resolve_effective_provider`、`resolve_single_tool_output_limit`、`resolve_tool_output_limit`、`REASONING_EFFORTS`、`RESERVED_TOOL_NAMES`、`LAYER7_NOTICE_NAMES`、`RUNTIME_EVENT_KINDS`、`PERSISTENT_RUNTIME_EVENT_KINDS`、`TRANSIENT_RUNTIME_EVENT_KINDS`、`SESSION_SCHEMA_VERSION`、`intersect_group_patterns` | 声明统一 `ProfileDefinition`（含 `maxOpenChildren` / `max_open_children`）、领域工具、动态工具组与按需 stdio MCP 工具源 |
| **会话与检视句柄** | `Session`、`SessionInspector`、`ConversationHandle`、`ConversationRegistry`、`InteractionChannel`、`SidebandCommit`、`WatchStream` | 多对话控制（5 动词 + `terminate` + `configure` + `post_to_inbox` + `resume`/`resume_all` + `when_idle`）、旁路与压缩、持久化 HITL 队列、18 事件观察流及全套只读轨迹 API（`branches`/`turns`/`messages_page`/`message_summaries`/`tool_facts`/`tool_facts_by_refs`/`artifact_source`/`read_artifact`） |
| **错误与时钟** | `ServiceError`、`ModelError`、`SystemClock`、`clock`、`use_clock` | 结构化错误契约与可注入确定性 UTC 时钟 |

---

## 源码 6 层无环架构与目录导航

源码位于 [src/solaris_agent/](src/solaris_agent/README.md)，按严格 6 层单向依赖组织（自动化 AST 静态测试强制守卫 **`133` 模块 `0` 向上依赖、`0` SCC、L1 `0` 磁盘/网络/子进程 I/O**）：

| 层级 | 模块目录 | 核心职责 |
|---|---|---|
| **L0** | `errors.py`、[util/](src/solaris_agent/util/README.md) | 统一错误契约、错误码、规范 JSON、可注入时钟与纯工具函数 |
| **L1** | [definitions/](src/solaris_agent/definitions/README.md)、[records/](src/solaris_agent/records/README.md) | 纯声明模型与 Schema v7 正交持久记录（含 12 类 `role: "event"`、`delegation:*` 与事件物化；严禁 I/O） |
| **L2** | [storage/](src/solaris_agent/storage/README.md)、[llm/](src/solaris_agent/llm/README.md) | 双粒度锁、惰性 `Journal`、v9 派生索引与 `fork`（零业务校准策略）；解耦式 `sse`/`usage`/`projection`/`wire`/三内置协议 → `estimate.py` |
| **L3** | [surface/](src/solaris_agent/surface/README.md) | 不可变 `HostSurfaceSnapshot`、`model_defaults()`、`binding_fallback`、`SkillLoader`、`ToolPool` 与 `implementationHash` v7 |
| **L4** | [runtime/](src/solaris_agent/runtime/README.md) | 提示词、工具执行门（含 `mcp_client.py`/`mcp_tool.py`/`image_artifact.py`）、五车道调度、8 层上下文与 L4 校准/压缩、旁路、8 协作工具与结算编排、11 相位 `ReActLoop` 与两阶段恢复 |
| **L5** | [observation/](src/solaris_agent/observation/README.md) → [session/](src/solaris_agent/session/README.md) → [server/](src/solaris_agent/server/README.md) | 只读轨迹/用量与 18 事件 `WatchStream`；私有 `_journal` 会话控制面；`AgentServer` 宿主与原子热更新 |

辅助目录：
- [openspec/](openspec/README.md)：Python 原生实现规格与存储演进提案。
- [examples/](examples/README.md)：基于标准库的最小 HTTP/SSE 参考交付层示例。
- [scripts/](scripts/README.md)：源码外 wheel 打包与独立虚拟环境消费验证脚本。
- [tests/](tests/README.md)：全量单元、集成、AST DAG 静态守卫与真实子进程 `SIGKILL` 崩溃恢复测试套件。

---

## 版本升级与许可证

- **`0.20.0` → `1.0.0`**：零破坏性变更，100% 延续 `0.20.0` 冻结公开 API、Schema v7、`INDEX_VERSION = 9` 与 `implementationHash` v7（既有 `0.19.0` / `0.20.0` v7 会话卷直接平滑打开）。自 `1.0.0` 起进入稳定主版本向后兼容承诺；完整历史变更与 `0.x` 升级指南见根 [CHANGELOG.md](../CHANGELOG.md)。
- **许可证**：Proprietary / All rights reserved，详见 [LICENSE](LICENSE)。
