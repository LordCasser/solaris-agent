## Implementation

- [x] 1.1 测量候选键/Arc 复制、timeline root COW、完整校验的记录访问和消息复制、独立冷重建。
- [x] 1.2 共享逐记录规则，热写集与旧引用失效时的完整回退；cold 保留逐批完整 oracle。
- [x] 1.3 不相关键保留 timeline Indexes Arc，不改 JSONL/公开 API/提交锁。

## Validation

- [x] 2.1 合法/损坏批次与独立 full Journal 逐批对照，旧 Arc 快照、冷重建、中间损坏后伪修复拒绝。
- [x] 2.2 实际 optimized owned guard 的 future 丢弃、完整行丢回执及 close 等待；复跑原半行、失败不发布、rewind 与旧资格竞争。
- [x] 2.3 默认/MCP 全回归、fmt/examples、实际 crate 源码外消费、本地 strict spec。
- [x] 2.4 根共同 HTTP/workflow/timeline 验收、独立对抗审查与最终清理 target。

最终证据见 [development](../../../../docs/development.md)。根共同验收已完成，统一归档；target 已清理。
