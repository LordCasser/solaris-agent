# Solaris Agent

Solaris Agent 是面向云端 AI 服务的进程内 Agent SDK。业务应用负责定义各场景的提示词、数据源、业务校验规则和对外 HTTP/SSE 路由；SDK 作为应用与大模型之间的执行基座，负责接纳请求、组织模型上下文、调度工具与子调查、维护持久状态，并处理停止与进程恢复。

仓库包含 TypeScript、Rust、Python 三套原生实现。三种语言遵循根 [OpenSpec](openspec/README.md) 定义的共同公开接口与可观察执行语义，内部并发模型、模块划分与存储编码按各自语言惯例独立实现。

| 目录 | 职责 |
|---|---|
| [typescript/](typescript/) | TypeScript 原生 SDK（Node.js >= 24）、模块说明与测试套件 |
| [rust/](rust/) | Rust 原生 crate、异步运行时与集成测试 |
| [python/](python/) | Python 原生包、asyncio 运行时与 pytest 套件 |
| [openspec/](openspec/) | 三语言共同的功能规格、数据契约与可观察执行语义 |
| [docs/](docs/) | 产品需求（PRD）、共同架构设计、开发验证指南与跨语言验收记录 |
| [examples/](examples/) | 基于公开包入口装配的独立业务服务示例 |
| [scripts/](scripts/) | 发布基线核对脚本与参考 HTTP 交付层对照检查 |

## 版本与兼容性

当前整体版本为 **`0.3.0`**，TypeScript、Python、Rust 三个语言包版本均为 `0.3.0`。本版支持分页续读和同树交接工具结果、召回已压缩的证据、按需发现工具与加载技能，以及 interactive 空闲手动压缩和同轮原位打断。[变更与升级说明](CHANGELOG.md) · [发布记录](docs/release.md#发布记录)

| 整体版本 | TypeScript 包 | Python 包 | Rust crate | 状态 |
|---|---|---|---|---|
| `0.3.0` | `0.3.0` | `0.3.0` | `0.3.0` | 本地发布基线，七项按需能力与核心交互归档 |
| `0.2.1` | `0.2.1` | `0.2.1` | `0.2.1` | 本地版本，Python 独立分发包 |
| `0.2.0` | `0.2.0` | `0.2.0` | `0.2.0` | 已冻结的发布基线：workflow 直接请求同 key 在途唯一、workflow 期限声明；`workflow-channel` 与 `session-configuration` schema 升至 `0.2.0` |
| `0.1.0` | `0.1.0` | `0.1.0` | `0.1.0` | 首个正式发布基线（tag `v0.1.0`） |

版本演进遵循以下规则：

- **`0.x.x` 阶段**：允许明确声明破坏性更新，不预设向后兼容层。兼容修复或内部重构递增 patch，新增公开能力或破坏性变更递增 minor，并在 [CHANGELOG](CHANGELOG.md) 中说明受影响的公开 API、共同 schema、执行语义及升级动作。
- **`1.0.0` 及之后**：同一大版本内默认保持兼容，常规破坏性变更延期至下一个大版本边界。无法延期的例外必须记录原因、影响范围、升级路径与验证证据。
- **统一发包与独立 schema**：正式发布时整体版本与三语言包版本同步递增，已发布版本及 tag 不得原地修改。跨语言共同数据契约使用独立的 schema 版本，仅在共同结构或语义变化时递增。

下表列出 `0.3.0` 的全部共同 schema。此前各版的映射见下方历史表及[发布记录](docs/release.md)。

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.3.0` | `session-service` | `0.3.0` | [持久接纳、投递状态（含同轮打断的 `pending`）、停止与显式恢复](openspec/specs/session-service/spec.md) |
| `0.3.0` | `session-configuration` | `0.3.0` | [配置选项、输入树预算与可发现技能目录](openspec/specs/session-configuration/spec.md) |
| `0.3.0` | `generation-channel` | `0.1.0` | [单次无工具生成与输出校验](openspec/specs/generation-channel/spec.md) |
| `0.3.0` | `workflow-channel` | `0.2.0` | [阶段检查点、稳定调用 key、工具事实与期限](openspec/specs/workflow-channel/spec.md) |
| `0.3.0` | `interactive-channel` | `0.3.0` | [多轮对话、空闲手动压缩与同轮原位打断](openspec/specs/interactive-channel/spec.md) |
| `0.3.0` | `loop-channel` | `0.1.0` | [固定间隔、轮次独立上下文与调度停止](openspec/specs/loop-channel/spec.md) |
| `0.3.0` | `tool-conversations` | `0.3.0` | [工具配对、附件续读、压缩历史召回与工具技能发现](openspec/specs/tool-conversations/spec.md) |
| `0.3.0` | `timeline-branches` | `0.2.0` | [分支历史、压缩采用范围继承与附件归属](openspec/specs/timeline-branches/spec.md) |
| `0.3.0` | `model-catalog` | `0.2.0` | [目录身份、请求冻结与 Chat 网关声明](openspec/specs/model-catalog/spec.md) |
| `0.3.0` | `usage-statistics` | `0.2.0` | [逐字段用量、召回合成及手动摘要计量](openspec/specs/usage-statistics/spec.md) |
| `0.3.0` | `conversation-delegation` | `0.2.0` | [受监督子调查与同树附件显式交接](openspec/specs/conversation-delegation/spec.md) |

**历史映射（`0.2.1` 工作树与当时的本地交付）**

| 整体版本 | 共同 schema | Schema 版本 | 覆盖范围与合同 |
|---|---|---|---|
| `0.2.1` | `session-service` | `0.2.0` | [会话身份、持久接纳、可信提交者、授权三态、停止优先级、显式恢复与只读观察](openspec/specs/session-service/spec.md) |
| `0.2.1` | `session-configuration` | `0.2.0` | [有限配置选项、skills 目录选择、输入配置冻结与输入树共享预算](openspec/specs/session-configuration/spec.md) |
| `0.2.1` | `generation-channel` | `0.1.0` | [单次无工具生成、完整输出校验与结果交付](openspec/specs/generation-channel/spec.md) |
| `0.2.1` | `workflow-channel` | `0.2.0` | [阶段检查点、稳定调用 key、必备 end 工具、工具事实读取与通道期限](openspec/specs/workflow-channel/spec.md) |
| `0.2.1` | `interactive-channel` | `0.2.0` | [多轮对话、忙碌队列、steer 补充、打断发送与最终助手回复](openspec/specs/interactive-channel/spec.md) |
| `0.2.1` | `loop-channel` | `0.1.0` | [固定间隔周期执行、轮次独立上下文与调度停止控制](openspec/specs/loop-channel/spec.md) |
| `0.2.1` | `tool-conversations` | `0.2.0` | [本机与 MCP 工具、提交者断言、结果持久化、有界模型投影、回执配对与阻塞压缩](openspec/specs/tool-conversations/spec.md) |
| `0.2.1` | `timeline-branches` | `0.1.0` | [同文件分支、安全截点、rewind 分支重选、固定历史与显式续行](openspec/specs/timeline-branches/spec.md) |
| `0.2.1` | `model-catalog` | `0.2.0` | [目录身份、请求冻结与 Chat 网关声明](openspec/specs/model-catalog/spec.md)，加入工作树后待下一版本发包。此前导出的 `0.2.1` Python 归档使用 `model-catalog@0.1.0` |
| `0.2.1` | `usage-statistics` | `0.1.0` | [逐字段确认、token 与缓存分项统计、覆盖率与多范围只读查询](openspec/specs/usage-statistics/spec.md) |
| `0.2.1` | `conversation-delegation` | `0.1.0` | [受监督子调查、无采样等待、ask 快照问答、send 线索投递与权限边界](openspec/specs/conversation-delegation/spec.md) |

Schema 版本只标识跨语言共同数据结构与可观察语义，不要求三种语言使用相同的内部类结构或 JSONL 物理记录格式。应用声明的 `channel.version`（会话记录中的 `contentVersion`）表示业务提示词与配置版本，`implementationHash` 表示宿主执行实现指纹，内部日志 `version` 表示单语言存储格式版本，三者均不替代共同 schema 版本。

## 核心能力与执行边界

不同 AI 业务场景在谁推进工作、何时交付结果、执行期间能否追加输入上存在本质差异。Solaris Agent 将执行规则划分为四类通用 channel，共享同一套持久接纳、权限检查、上下文预算和恢复机制：

| Channel | 适用场景 | 执行与输入规则 |
|---|---|---|
| `generation` | 响应推荐、智能呈现、单次结构化生成 | 每个 session 接纳一条业务输入，无多轮对话与工具调用；输出通过 `readOutput` 校验后才作为最终结果交付 |
| `workflow` | 告警富化、初步研判、恶意文件分析、规则生成 | 程序通过 `initial` 与 `advance` 推进阶段并保存检查点；调查过程强制通过 `end` 工具提交结构化候选，由父流程核对工具事实后决定是否采纳 |
| `interactive` | 对话式查询、连续追问、Playbook 协同修改 | 用户输入触发各轮对话，主轮以最终助手回复完成；回答期间新输入默认排队（`followUp`），也可在安全边界补充（`steer`）、打断主回答采样并在原轮续答（`interrupt`），或打断后开启新轮（`interruptAndSend`） |
| `loop` | 周期性安全巡检、定时状态汇总 | 首次提交固定输入后保存长期调度并立即执行首轮，此后按固定间隔触发；轮次不重叠，错过的时间点不补执行，各轮使用独立上下文 |

围绕四类 channel，SDK 提供以下核心机制：

1. **持久接纳与幂等重试**：输入写入 session Journal 后才向调用方确认。相同 `requestId`（1 至 128 字符）重复提交时直接返回首次接纳句柄，不覆盖原输入内容，也不重复触发模型调用。
2. **三态授权与请求冻结**：每次宿主授权检查区分允许（`true`）、明确拒绝（`false`，返回 403）与当前无法确认（返回 503，或执行侧落 `blocked` 检查点等待）。准备模型请求时固定 `providerId/modelId`、历史前缀和材料来源；派发前与读取时重新核对当前权限，材料撤权时不删改已冻结请求冒充原请求重试。
3. **停止优先与显式恢复**：取消决定先落盘再等待在途执行收尾，迟到的模型成功响应不能覆盖已保存的停止决定。进程重启后查询与观察保持只读，宿主显式调用 `recover` 时先收尾已保存的停止、到期与中断状态，再根据当前 `execute` 权限决定是否从检查点继续。
4. **工具取证与受监督委派**：工具原始结果与模型可见的有界投影分别保存，大参数与大结果写入不可变附件并按片段读取。`workflow`、`interactive` 与 `loop` 支持按 `limits.maxConcurrentTools` 并发执行独立工具批次，以及在 `delegation` 约束下创建受监督的子调查，通过 `observe(wait=true)` 无采样等待、通过 `ask` 对闭合快照问答、通过 `send` 投递线索。宿主可按输入绑定可信提交者，并为指定 MCP 工具签发独立断言。 [提交者接入设计](openspec/changes/2026-11-19-tool-submitter/design.md)
5. **分支重选与阻塞压缩**：`interactive` 与 `workflow` 在同一 session 日志内维护分支时间线，空闲时可从完整提交的安全点 `rewind` 创建新分支，旧分支的输入与证据仍可按原提交范围读取。上下文接近模型窗口上限或触发长度溢出时，运行时对已闭合的旧历史范围执行一次阻塞摘要压缩，保留固定指令、已接纳输入原文和未配对工具消息。
6. **有界观察与用量核对**：客户端可通过 `watch` 订阅已提交活动、输入进度、主轮消息与流式正文预览（单观察者上限 32 条通知、1 MiB 正文预算），断开观察不影响业务执行。用量统计按完整 `providerId/modelId` 与调用角色（主回答、摘要、问答）逐字段累加，未报告字段保持未知而不补零。

宿主可通过 Provider 目录接入自定义 Chat Completions 网关，包括精确 POST 地址、query、静态 header 和自定义单凭证认证头。会话选中的完整模型 key 决定本次调用的授权、网关、凭证和流上限。模型输入预算计入本次选择的技能快照正文。 [模型接入](docs/design/runtime/07-models.md#72-provider协议和模型) · [上下文预算](docs/design/runtime/08-context-budget.md)

当前 SDK 仅提供进程内编程接口。HTTP/SSE 路由适配、身份认证、提前后台自动压缩、跨会话反馈闭环（Feedback）与内容发布流程不属于当前核心包已交付范围；目标服务接口与演进规划见 [架构设计](docs/design/README.md) 与 [待确认清单](docs/prd/deferred-decisions.md)。

## 文档分层与阅读入口

项目文档按职责分为三层，通过链接互相引用：

| 层级 | 位置 | 内容 |
|---|---|---|
| 根层 | `README.md`、[docs/](docs/README.md)、[openspec/](openspec/README.md) | 产品需求、共同架构设计、跨语言共同规格、发布流程与跨语言验收记录 |
| 语言包层 | [typescript/README.md](typescript/README.md)、[rust/README.md](rust/README.md)、[python/README.md](python/README.md) | 各语言公开 API、安装与构建命令、并发与资源管理、打包消费验证 |
| 源码模块层 | 各语言 `src/**/README.md` 与 `test(s)/README.md` | 模块职责边界、上下游关系、当前能力与逐文件说明 |

常用入口：

- **理解场景与范围**：阅读 [产品需求 PRD](docs/prd/README.md) 与 [交付记录](docs/prd/delivery-plan.md)。
- **理解系统架构与机制**：阅读 [Solaris Agent 架构设计](docs/design/README.md) 与 [共同 OpenSpec 规格](openspec/README.md)。
- **本地开发、测试与打包验证**：阅读 [开发与验收入口](docs/development.md)、[发布流程](docs/release.md) 与 [跨语言实施矩阵](docs/implementation-matrix.md)。

## 快速验证

在仓库根目录可执行三语言测试与规格检查（TypeScript 需 Node.js >= 24）：

```sh
(cd typescript && PATH=/opt/homebrew/bin:$PATH npm test)
(cd python && .venv/bin/python -m pytest -q tests)
(cd rust && cargo test)
openspec validate --all --strict --no-interactive
python/.venv/bin/python scripts/check-release.py
```

源码目录之外的实际分发产物（npm tarball、Python wheel、Rust `.crate`）消费验证命令见 [开发与验收入口](docs/development.md#sdk-包消费与发布检查)。

## 许可证与分发

本项目及 TypeScript、Python、Rust 三个语言包均采用 **Proprietary / All rights reserved** 许可，完整条款见 [LICENSE](LICENSE)。未经版权持有人书面许可，不得使用、复制、修改、发布或分发；三个语言包仅用于私有 registry 或书面授权交付，不发布至公共 npm、PyPI 或 crates.io。
