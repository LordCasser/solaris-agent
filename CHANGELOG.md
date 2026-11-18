# Changelog

本项目从 `0.1.0` 开始记录正式发布。版本政策见[根 README](README.md#版本与兼容性)，发布操作见[发布流程](docs/release.md)。

## 0.2.0 — workflow 在途唯一与期限声明（2026-11-19）

### 交付

- **直接请求同 key 在途唯一**：workflow 同一次 `advance` 内，第二条同 key 在途 `request()` 在配置解析、缓存查找与第二次外部动作之前以 `invalid-workflow-call` 拒绝，零外部动作；在途集合独立于调查集合，不阻塞 `save`/`finish`。修复稳定 key 并发重复导致的静默双采样双计费。change：`2026-11-18-unique-direct-request-key`。
- **workflow 期限声明**：`WorkflowChannel` 可声明 `timeoutMs`（与 generation/interactive/loop 同形校验），接纳与显式续行各按**自己的接纳时刻**写 `deadlineAt`；同输入 recover 沿用原期限不刷新（跨重启硬上限：能拒绝逾期成功，不承诺停机期间按时送达）；续行重算沿用 timeline-branches 既有合同。配置面以声明值为 ceiling 开放 `limits.timeoutMs`（既有 bounds/ranged 链条结构性只收紧）；`timeoutMs` 与 loop 一致不入实现哈希。change：`2026-11-19-workflow-deadline-declaration`。
- 声明处文档微修：Rust `ValidateOutput` 参数顺序 `(output, 状态)`；三语言 advance 检查点语义（`state` 仅 initial 写入、`save` 追加 `saved["n"]`）。

### 共同合同

- 整体版本与三语言包版本：`0.2.0`。
- 共同 schema：`workflow-channel` 升 `0.2.0`（两项公开语义变更：直接请求同 key 在途唯一、workflow 期限声明，后者同时新增声明面结构）；`session-configuration` 升 `0.2.0`（向声明了期限的 workflow 开放 `limits.timeoutMs`）；其余 9 项维持 `0.1.0`。历史合同链接到 `v0.1.0` tag。

### 兼容性与升级

- 新公开能力，0.x 阶段允许的 minor 递增；**未声明/未使用新行为时三语言行为与 `0.1.0` 一致**（未声明的 workflow 记录无 `deadlineAt`，缺失即无期限，旧数据卷冷开兼容）。
- 受影响公开 API：`WorkflowContext.request`（同 key 在途拒绝）、workflow channel 声明面（`timeoutMs` 可选）、session 配置面（workflow 的 `limits.timeoutMs`）。
- **Rust 升级动作**：`WorkflowChannel` 增加了 `timeout_ms` 字段，下游以结构体字面量构造该声明的代码须补 `timeout_ms: None`（或具名声明）；`define_workflow_channel` 声明路径不变。
- 下游无需强制升级动作；声明期限后过期的成功提交将被拒绝，属预期语义。

### 验证

- 三语言全量：TypeScript **2678/2678**、Python **1694 passed / 1822 subtests**、Rust 全量 exit 0（含定向 9+3 项新场景）。
- 新行为验收均为时钟注入、真实接纳/advance/recover 入口，覆盖缺省回归、崩溃跨期限（含零进度边界）、blocked 到期/未到期、过期父流程续行新窗口、配置面只收紧、停止优先序与旧卷冷开。
- 受控协议与本地分发消费，不代表真实 provider、业务 MCP、生产 IAM 或主机断电验收。

## 0.1.0 — 首次正式发布（2026-11-17 源码基线冻结；registry 发布待执行）

### 交付

- TypeScript、Python、Rust 三套原生云端 agent SDK，共用根 OpenSpec 的公开接口与可观察执行语义。
- 四种 channel：单次 generation、interactive 连续对话、workflow 检查点调查、固定间隔 loop。
- 持久接纳、原 requestId 幂等、显式 recover、停止优先级、冻结请求、工具配对和只读观察。
- 工具注册、workflow `end` 工具与工具事实读取；可选 MCP 按需依赖。
- 父子 conversation 委派：创建、观察/等待、ask/send、局部取消、权限与代数边界。
- timeline 分支、安全点、rewind、固定历史、显式 workflow continuation 和分支控制。
- 闭合 step 的阻塞压缩、steer、普通工具批有界并行、同阶段并行调查。
- session 配置、skills 目录选择、共享执行预算、usage/activity/context/响应/工具值读取。
- session metadata、列表、删除与授权动作面；卷锁和单写者生命周期。

### 共同合同

- 整体版本与三语言包版本：`0.1.0`。
- 共同 schema：`session-service`、`session-configuration`、`generation-channel`、`workflow-channel`、`interactive-channel`、`loop-channel`、`tool-conversations`、`timeline-branches`、`model-catalog`、`usage-statistics`、`conversation-delegation`，均为 `0.1.0`。
- 各语言内部 JSONL、记录类型和投影不属于公共 API，不承诺跨语言互开数据卷。

### 验证

- 三语言各自全量测试、类型检查/编译检查和源码外实际分发产物消费。
- 根 OpenSpec 严格校验、版本/锁文件/schema 映射检查和参考 HTTP 交付层对照。
- 受控协议、本地 HTTP 和临时数据卷通过；未包含真实 provider、业务 MCP、生产 IAM 或主机断电验收。

### 已知限制

- HTTP/SSE 路由、认证、部署和业务前端由使用方装配，SDK 只提供进程内 API。
- 手动或提前压缩、权限模型分类、`load_skill`/preloadSkills、额外内置协议、通用 hook、跨 session report 和 feedback 尚未交付。
- 许可证为 Proprietary / All rights reserved；不发布到公共 registry，授权分发需单独书面许可。
