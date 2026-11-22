# Solaris Agent for Python

`solaris-agent`（Python 包 `solaris_agent`，当前版本 **`0.3.0`**，要求 Python >= 3.12）是 Solaris Agent 的原生异步进程内 SDK。业务应用通过包根入口装配模型服务商（`providers`）、本机工具与可选 stdio MCP 工具源（`registered_tools`/`mcp_sources`）、四类业务通道（`generation`、`workflow`、`interactive`、`loop`）以及三态授权与凭证解析回调；SDK 基于 `asyncio` 事件循环与操作系统数据卷独占锁管理会话生命周期、JSONL 原子提交、上下文构建与闭合步阻塞压缩、工具取证、受监督父子对话委派、分支时间线 `rewind`、显式恢复（`recover`）与有界观察流（`watch`）。

对外 HTTP 路由、SSE 编码、身份认证与进程监听由宿主服务自行包装；基于标准库的最小参考交付层见 [examples/http_server.py](examples/http_server.py)。跨语言共同行为规格由根 [OpenSpec](../openspec/README.md) 定义，Python 运行时特有的实现约束见 [python/openspec/](openspec/README.md)。

## 运行环境、可选依赖与快速验证

核心包默认零第三方强依赖（`pyproject.toml` 的 `dependencies = []`），外部协议按需通过可选 extra 安装：

- `solaris-agent[aiohttp]`：启用默认 `ChatCompletions` HTTP SSE 传输所需的 `aiohttp`。
- `solaris-agent[mcp]`：启用 stdio MCP 工具源（`define_mcp_tools`）所需的官方 `mcp` 客户端。
- `solaris-agent[dev]`：包含 `pytest` 等开发测试依赖。

在仓库根目录或 `python/` 目录下运行测试与打包边界检查：

```sh
cd python
.venv/bin/python -m pytest -q tests
.venv/bin/python scripts/check-package.py
.venv/bin/python scripts/check-package.py --mcp
```

Windows 上可以在 Python 3.12 或更新版本的开发环境中定向验证卷争用、进程退出释放、二进制索引与 wheel 冷重开。先安装开发依赖和 `build`，再从 `python/` 运行：

```powershell
python -m pytest -q tests/test_volume_lock.py tests/test_journal_index_io.py
python scripts/check-package.py
```

当前 Windows 适配覆盖卷锁和可重建索引。超过 8 KiB 的模型 `blocks` 进入独立的权威附件路径，该路径仍依赖 POSIX 风格的目录同步，Windows 上可能以 `storage-failed` 拒绝提交。 [存储实现](src/solaris_agent/storage/README.md)

## 公开导出入口（`solaris_agent/__init__.py`）

`solaris_agent` 包根的 `__all__` 仅导出应用装配与会话操作所需的 10 个核心符号，内部 `Journal`、状态字典与辅助函数不作为公共 API 暴露：

| 类别 | 导出符号 | 说明 |
|---|---|---|
| 服务宿主入口 | `create_agent_server` | 校验通道、模型目录与工具定义，获取数据卷独占锁并返回 `AgentServer` 实例。`providers` 支持 [Chat 网关地址、query、header 与单凭证配置](../openspec/specs/model-catalog/spec.md) |
| 通道声明工厂 | `define_generation_channel`、`define_workflow_channel`、`define_interactive_channel`、`define_loop_channel` | 声明四类通道的模型配置、系统指令、采样限额、工具上限、延迟工具目录名单（interactive 主通道、命名配置与委派目标可与 `tools` 同级声明 `deferredTools`；省略与空名单全部直接展示）、委派拓扑与输出校验回调 |
| 工具声明工厂 | `define_tool`、`define_mcp_tools` | 定义本机工具（参数 Schema、幂等重放属性、来源解析与模型有界投影）及 stdio MCP 工具源。MCP 源可按远端工具名冻结可选的提交者断言策略 |
| 工作流上下文类型 | `WorkflowContext` | 供宿主 `advance(checkpoint, ctx)` 回调发起直接请求、创建阶段调查、读取工具事实与推进阶段的句柄类型 |
| 结构化错误 | `ServiceError`、`ModelError` | 携带稳定 `code`、`status`、`retryable` 与受限脱敏 `details` 的异常类 |

## 源码模块分层与目录导航

源码采用 `src/` 布局，位于 [src/solaris_agent/](src/solaris_agent/README.md)，按单向依赖分层组织，每个子目录均维护对应的 `README.md`：

| 模块目录 | 架构位置与核心职责 |
|---|---|
| [src/solaris_agent/definitions/](src/solaris_agent/definitions/README.md) | 公开装配声明与静态校验：四类通道定义、会话配置表面（`configuration`）、委派声明、Provider/Model 目录与本机/MCP 工具定义 |
| [src/solaris_agent/errors/](src/solaris_agent/errors/README.md) | 错误契约：`ServiceError` 与 `ModelError` 异常类、稳定错误码与受限诊断详情边界 |
| [src/solaris_agent/server/](src/solaris_agent/server/README.md) | 进程内服务宿主：`create_agent_server` 装配校验、每通道 `implementationHash` 计算、会话内存注册表、MCP 工具刷新与卷锁生命周期管理 |
| [src/solaris_agent/session/](src/solaris_agent/session/README.md) | 单会话协调核心：输入幂等接纳、三态授权门、取消与停止优先级、两阶段显式 `recover`、分支 `rewind`、显式 `rebind`、有界 `watch` 与只读查询入口 |
| [src/solaris_agent/core/](src/solaris_agent/core/README.md) | 执行组合层总入口，协调上下文组装、模型采样、工具批次、对话轮次与表面视图投影 |
| [src/solaris_agent/core/execution/](src/solaris_agent/core/execution/README.md) | 共享模型轮次派发（`round`）、调用期资格守卫（`qualification`）、闭合步阻塞压缩编排（`compaction`）、双层调用配额（`tree_quota`）及 `generation`、`interactive`、[workflow/](src/solaris_agent/core/execution/workflow/README.md)、[loop/](src/solaris_agent/core/execution/loop/README.md) 执行器 |
| [src/solaris_agent/core/conversation/](src/solaris_agent/core/conversation/README.md) | 主对话与 `Turn` 记录管理、成组消息追加、同步收件箱投递（`inbox`）及 [delegation/](src/solaris_agent/core/conversation/delegation/README.md) 受监督父子对话与有向等待图防环 |
| [src/solaris_agent/core/context/](src/solaris_agent/core/context/README.md) | 模型上下文组装（固定围栏前缀、有效历史投影、紧邻取消轮停止说明）与阻塞压缩纯规则层（闭合区间选择、摘要校验、历史替换与来源还原） |
| [src/solaris_agent/core/model/](src/solaris_agent/core/model/README.md) | 逻辑模型请求冻结（`requestRef`、预算快照、三轴归属）、配置 `selection` 换算、单次 `attempt` 发送、流式预览观察与失败诊断脱敏过滤 |
| [src/solaris_agent/core/tool/](src/solaris_agent/core/tool/README.md) | 工具注册表、参数解析与不可变附件持久化、串行与按 `maxConcurrentTools` 有界并发批次执行、原始证据与有界模型投影、`read_artifact`、`end`、延迟工具目录搜索（`search_tools`）及可选 `mcp` 客户端 |
| [src/solaris_agent/core/surface/](src/solaris_agent/core/surface/README.md) | 从已提交记录派生的纯只读视图：会话摘要、输入进度与终态、已提交响应、冻结上下文预算、活动快照、工具事实分页、工具事件游标与五项 Token/缓存统计 |
| [src/solaris_agent/core/prompts/](src/solaris_agent/core/prompts/README.md) | 随包分发的系统提示词文本资产（`baseline.md`、`guard.md`、`summary.md`） |
| [src/solaris_agent/records/](src/solaris_agent/records/README.md) | 持久化记录的语义解释与重放校验：实现绑定、工具来源快照、闭合步边界、`workflow` 检查点、`loop` 调度与 `timeline` 分支索引 |
| [src/solaris_agent/storage/](src/solaris_agent/storage/README.md) | 物理存储层：独占卷锁（`VolumeLock`）、JSONL `Journal` 追加与 `os.fsync`、尾行修复、内存版本索引、响应正文去重编码（`response`）与按需派生发布索引（`journal_index`） |
| [src/solaris_agent/llm/](src/solaris_agent/llm/README.md) | 出向模型协议适配：基于可选 `aiohttp` 的 Chat Completions 流式请求发送、SSE 帧解析、双字节上限控制、五项 Token 用量归一及错误分类 |
| [src/solaris_agent/util/](src/solaris_agent/util/README.md) | 零业务状态的横切基础函数：JSON 深拷贝、UUID 生成、可注入时钟（`SystemClock`）与公开错误码状态表（`codes`） |

辅助目录：

- [openspec/](openspec/README.md)：Python 原生运行时规格（`native-runtime`）与语言内部变更记录。
- [examples/](examples/README.md)：基于标准库与 `asyncio` 的 HTTP/SSE 参考交付层实现。
- [scripts/](scripts/README.md)：源码外 wheel 打包与独立虚拟环境消费验证脚本。
- [tests/](tests/README.md)：基于 `pytest` 的单元、契约、对抗与真实子进程 `SIGKILL` 故障恢复测试套件。

## 并发、存储与资源管理要点

1. **单事件循环与无 `await` 同步提交段**：在单个 `asyncio` 事件循环内，`Session` 的状态校验、变更暂存、`Journal.append`（`write` + `flush` + `os.fsync`）与内存镜像更新均在不含 `await` 的同步片段内原子完成；所有宿主回调（同步或协程）与模型流等待均在提交临界区外执行，返回后复核调用期资格（`Qualification`）、会话生命周期与停止决定。
2. **显式生命周期锁**：`VolumeLock` 锁定 `<data_dir>/.solaris-agent.lock`。POSIX 使用 `fcntl.flock`，Windows 使用 `msvcrt.locking`。服务持有该句柄，直到显式 `await server.close()` 或进程退出。 [卷锁实现](src/solaris_agent/storage/README.md#核心能力)
3. **响应去重与按需前缀水合（Hydrate）**：`storage/response.py` 将超过 8 KiB 的模型响应 `blocks` 写入 `<stem>.artifacts/<sha256>.json` 并在派生记录中通过 `responseRef` 引用；`storage/journal_index.py` 维护 `<stem>.index/` 派生读索引，`loop` 与 `generation` 冷打开时在校验 manifest 通过后启用 hydrate 按需物化已发布前缀，任何失配均整体回退到从头全量重放。
