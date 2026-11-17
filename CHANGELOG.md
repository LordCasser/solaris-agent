# Changelog

本项目从 `0.1.0` 开始记录正式发布。版本政策见[根 README](README.md#版本与兼容性)，发布操作见[发布流程](docs/release.md)。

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
