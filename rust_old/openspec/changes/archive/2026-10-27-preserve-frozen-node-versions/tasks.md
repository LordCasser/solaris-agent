## Implementation

- [x] 1.1 实际 full/hot Journal 复现同值旧 node 重采样资源参数，确认公开 runtime 入口范围。
- [x] 1.2 已提交 node 复用原 path/resources，不同值继续原 validator 拒绝。
- [x] 1.3 对照旧 payload、Arc 快照、安全点、rewind、后继资源与各自独立 cold；扩展 append 失败不发布测试。

## Validation

- [x] 2.1 默认 124 项、MCP 129 项完整回归、examples、格式及 diff 检查通过。
- [x] 2.2 实际 crate 源码外消费默认 3 项/MCP 4 项、原生 OpenSpec strict 与文档链接检查通过。
- [x] 2.3 与 Python D-J02 及 TypeScript 共同冻结语义核对后，由根任务统一归档。


根共同 HTTP 13、workflow 15、timeline 4、Journal 6 组已全部通过；Python 252、TypeScript 251，跨语言核对与 Python 作者对本修复的独立审查完成。详见 [根审查](../../../../../docs/native-sdk-audit.md) 与 [Python D-J02](../../../../../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/tasks.md)。其他冻结债务 D-J03/D-J04 仅登记设计，不计作本 change 已修复内容。

本轮刷新 Python/Rust 分发包并核对四个 SDK 归档的 81 个运行时/构建文件与源码一致；cargo clean 释放项目 4.5 GiB，保留锁文件、分发包与全局缓存。
