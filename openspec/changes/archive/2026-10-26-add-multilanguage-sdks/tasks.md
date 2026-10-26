# 实施任务

## 1. TypeScript 与仓库结构
- [x] 1.1 等待审查完成，固定 `9253eaf` 基线。
- [x] 1.2 移入 `typescript/`，修正开发与 Docker 命令；179 项回归通过。
- [x] 1.3 增加共享规格、逐语言验收规则与实施矩阵。

## 2. Python
- [x] 2.1 原生 session、generation、JSONL、协议与授权/取消/恢复。
- [x] 2.2 workflow、native/MCP 工具、证据与调查恢复。
- [x] 2.3 interactive 队列、消息历史与正文事件。
- [x] 2.4 loop 与阻塞压缩，覆盖原期限和剩余额度。
- [x] 2.5 HTTP、示例、完整对抗性回归和安装验证。

## 3. Rust
- [x] 3.1 原生 session、generation、JSONL、协议与授权/取消/恢复。
- [x] 3.2 workflow、native/MCP 工具、证据与调查恢复。
- [x] 3.3 interactive 队列、消息历史与正文事件。
- [x] 3.4 loop 与阻塞压缩，覆盖原期限和剩余额度。
- [x] 3.5 HTTP、示例、完整对抗性回归和 crate 验证。

## 4. 共同验收
- [x] 4.1 对照共享 spec 核对三种语言关键场景，记录测试证据。
- [x] 4.2 更新矩阵、开发文档与语言入口，验证 OpenSpec 和完整测试。
- [x] 4.3 提交完成的移植，清理 Rust 编译残留后归档 change。

验证证据见 [实施矩阵](../../../../docs/implementation-matrix.md)。实现提交 `7a9d851`；Cargo 清理移除 2.0 GiB 编译产物。
