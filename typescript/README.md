# Solaris Agent for TypeScript

`solaris-agent`（TypeScript，当前版本 **`0.2.1`**）是 Solaris Agent 的 Node.js 原生进程内 SDK。业务应用通过包根入口装配模型服务商（`providers`）、本机与 MCP 工具（`registeredTools`/`mcpSources`）、四类业务通道（`generation`、`workflow`、`interactive`、`loop`）以及三态授权与凭证解析回调；SDK 在单数据卷独占锁保护下管理会话生命周期、JSONL 原子提交、上下文构建与阻塞压缩、工具取证、受监督父子对话委派、分支时间线 `rewind`、显式恢复（`recover`）与有界观察流（`watch`）。

对外 HTTP 路由、SSE 帧传输、身份认证与进程监听由宿主应用负责；可复制裁剪的参考交付层见 [examples/http-server.ts](examples/http-server.ts)。跨语言共同行为规格由根 [OpenSpec](../openspec/README.md) 定义，TypeScript 运行时特有的实现约束见 [typescript/openspec/](openspec/README.md)。

## 运行环境与快速验证

本包采用原生 ESM 构建，`package.json` 的 `engines` 要求 **Node.js >= 24.0.0**（[src/storage/lock.ts](src/storage/lock.ts) 使用 Node 24 内置的 `node:sqlite` 实现跨进程数据卷独占锁）。若开发机默认 `PATH` 指向旧版 Node，执行命令前需显式注入 Node 24+ 路径：

```sh
cd typescript
PATH=/opt/homebrew/bin:$PATH npm ci
PATH=/opt/homebrew/bin:$PATH npm test
PATH=/opt/homebrew/bin:$PATH npm run check
PATH=/opt/homebrew/bin:$PATH npm run test:package
```

- `npm run build`：执行 `tsc -p tsconfig.json` 编译至 `dist/`，并将运行时提示词资产 `src/core/prompts/` 复制到 `dist/src/core/prompts/`。
- `npm test`：先执行构建，再通过 `node --test dist/test/*.test.js` 运行完整测试套件。
- `npm run check`：执行 `tsc --noEmit` 严格类型检查。
- `npm run test:package`：运行 [scripts/check-package.mjs](scripts/check-package.mjs)，在源码目录之外的临时工程中安装 `npm pack` 生成的实际 `.tgz` 产物，验证 ESM 运行时导入与 TypeScript 类型消费。

## 公开导出入口（`src/index.ts`）

包根 `solaris-agent`（对应 `dist/src/index.js` 与 `dist/src/index.d.ts`）仅暴露应用装配与会话操作所需的最小稳定表面，内部 `Journal`、状态表与模块实现类不对外导出：

| 类别 | 导出符号 | 说明 |
|---|---|---|
| 运行时入口 | `createAgentServer` | 校验通道、模型目录与工具定义，获取数据卷独占锁并返回 `AgentServerHandle`。`providers` 支持 Chat 网关地址、query、header 与单凭证配置，模型派发按选中的完整目录 key 使用其 Provider 和当前执行权。[模型目录合同](../openspec/specs/model-catalog/spec.md) |
| 通道声明工厂 | `defineGenerationChannel`、`defineWorkflowChannel`、`defineInteractiveChannel`、`defineLoopChannel` | 声明四类通道的模型配置、系统指令、采样限额、工具上限、委派拓扑与输出校验回调 |
| 工具声明工厂 | `defineTool`、`defineMcpTools`、`McpToolSource`、`McpSubmitterAttestation`、`McpSubmitterClaims` | 定义本机工具（含参数 Schema、幂等重放属性、来源解析与模型有界投影）及 stdio MCP 工具源；可选按远端原名冻结提交者断言的签发与结果投影 |
| 错误类型 | `ServiceError`、`ModelError` | 携带稳定 `code`、状态提示值与受限脱敏 `details` 的结构化错误类 |
| 公开句柄与查询类型 | `AgentServerHandle`、`SessionHandle`、`SubmissionHandle`、`WorkflowContext`、`SubmitMode`、`SubmitOptions`、`Submitter`、`UsageQuery`、`UsageView`、`ActivityQuery`、`ActivityView` | 供宿主进行类型安全调用的只读接口与参数类型 |

## 源码模块分层与目录导航

源码位于 [src/](src/README.md)，按单向依赖分层组织，每个子目录均维护对应的 `README.md`：

| 模块目录 | 架构位置与核心职责 |
|---|---|
| [src/definitions/](src/definitions/README.md) | 公开装配声明与静态校验：四类通道定义、配置选项（`configuration`）、委派声明、Provider/Model 目录与本机/MCP 工具定义 |
| [src/errors/](src/errors/README.md) | 错误契约：`ServiceError` 与 `ModelError` 类型定义、稳定错误码与受限诊断详情边界 |
| [src/server/](src/server/README.md) | 进程内服务宿主：`createAgentServer` 装配校验、每通道 `implementationHash` 计算、会话内存注册表、MCP 工具刷新与卷锁生命周期管理 |
| [src/session/](src/session/README.md) | 单会话协调核心：输入幂等接纳、三态授权门、取消与停止优先级、两阶段显式 `recover`、分支 `rewind`、显式 `rebind`、有界 `watch` 与只读查询入口 |
| [src/core/](src/core/README.md) | 执行组合层总入口，协调上下文构建、模型采样、工具批次、对话轮次与表面视图投影 |
| [src/core/execution/](src/core/execution/README.md) | 模型请求派发（`dispatchAttempt`）、闭合步阻塞压缩编排、输入树共享配额（`treeQuota`）及 [interactive](src/core/execution/interactive/README.md)、[workflow](src/core/execution/workflow/README.md)、[loop](src/core/execution/loop/README.md) 执行器 |
| [src/core/conversation/](src/core/conversation/README.md) | 对话消息与 `Turn` 记录管理、工具回执配对校验、同步收件箱投递（`inbox`）及 [delegation](src/core/conversation/delegation/README.md) 受监督父子对话与有向等待图防环 |
| [src/core/context/](src/core/context/README.md) | 模型上下文组装（固定围栏前缀、有效历史投影、紧邻取消轮停止说明）与阻塞压缩纯规则层（闭合区间选择、摘要校验、历史替换与来源还原） |
| [src/core/model/](src/core/model/README.md) | 逻辑模型请求冻结（`requestRef`、预算快照、`origin`/`purpose`/`owner` 归属）、`selection` 换算、单次 `attempt` 发送、流式预览观察与失败诊断过滤 |
| [src/core/tool/](src/core/tool/README.md) | 工具注册表、JSON Schema 校验、参数持久化、串行与按 `maxConcurrentTools` 有界并发批次执行、原始证据与不可变附件、有界模型投影、`read_artifact`、`end` 与 stdio MCP 客户端 |
| [src/core/surface/](src/core/surface/README.md) | 从已提交记录派生的纯只读视图：会话摘要、输入进度与终态、已提交响应、冻结上下文预算、活动快照、工具事实分页、工具事件游标与五项 Token/缓存统计 |
| [src/core/prompts/](src/core/prompts/README.md) | 随包分发的系统提示词文本资产（无工具围栏 `baseline.md`、材料隔离围栏 `guard.md`、阻塞压缩模板 `summary.md`） |
| [src/records/](src/records/README.md) | 持久化记录的语义解释与重放校验：实现绑定、工具来源快照、`attempt` 键裁决、闭合步边界、`workflow` 检查点、`loop` 调度与 `timeline` 分支索引 |
| [src/storage/](src/storage/README.md) | 物理存储层：`node:sqlite` 独占卷锁（`VolumeLock`）、JSONL `Journal` 追加与 `fsync`、尾行修复、内存读索引、响应正文去重编码（`newresponse`）与按需派生发布索引（`journalIndex`） |
| [src/llm/](src/llm/README.md) | 出向模型协议适配：Chat Completions 流式请求编码、SSE 帧解析、语义与传输字节双上限控制、五项 Token 用量归一及错误分类 |
| [src/util/](src/util/README.md) | 零业务状态的横切基础函数：JSON 可持久化校验与深拷贝、规范化序列化、UUID 生成与可注入时钟（`Clock`） |

辅助目录：

- [openspec/](openspec/README.md)：TypeScript 原生运行时规格（`native-runtime`）与语言内部变更记录。
- [examples/](examples/README.md)：基于 `node:http` 的 HTTP/SSE 参考交付层实现。
- [scripts/](scripts/README.md)：源码外 tarball 打包与消费验证脚本。
- [test/](test/README.md) 与 [test/fixtures/](test/fixtures/README.md)：基于 `node:test` 的单元、契约、对抗与真实子进程 `SIGKILL` 故障恢复测试套件。

## 并发、存储与资源管理要点

1. **单事件循环与同步提交边界**：Node.js 在单线程事件循环上运行。`Journal` 的批次校验与落盘（`write` + `fsyncSync`）在同步临界区内完成，内存 `records` 镜像与批次读索引仅在 `fsyncSync` 成功后更新；所有异步宿主回调（`authorize`、`resolveCredential`、工具 `execute`、`workflow` 的 `advance`）和网络流均在提交临界区外执行，返回后重新核对会话生命周期、分支头与停止决定。
2. **响应与工具参数去重存储**：为防止多轮长对话或大体积工具参数触发单行 1 MiB JSONL 批次上限，`storage/newresponse.ts` 将超过 8 KiB 的模型响应块写入 `<stem>.artifacts/<sha256>.json` 并在派生记录中通过 `responseRef` 引用；大体积工具参数与原始证据同样落盘为不可变附件并校验摘要。
3. **派生读索引与按需前缀发布**：`storage/journalIndex.ts` 在追加或尾修满阈值（1 MiB 或 128 批）以及 `rewind` 提交时生成 `<stem>.index/` 不可变索引与清单。`loop` 与 `generation` 冷打开时若校验清单完整匹配，直接按需物化已发布前缀并仅重放尾部；一旦发现任何摘要或偏移失配，立即无感回退到从 `main.jsonl` 首行全量顺序重放。
