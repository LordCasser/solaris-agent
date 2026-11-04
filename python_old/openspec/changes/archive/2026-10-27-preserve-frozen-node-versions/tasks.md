## Implementation

- [x] 1.1 固化既有同值旧 node 与摘要来源修改的仓库红测，确认公开入口仅生成新 UUID head。
- [x] 1.2 在 `Indexes.prepare()` 统一拒绝已提交 node ID（包括同值），使 prepare、publish、cold 解释一致。

## Validation

- [x] 2.1 对照 full/hot/独立 cold、旧请求/摘要来源/快照/root、同批其他事实、半行/完整行丢回执与候选不发布。
- [x] 2.2 验证公开 rewind 与显式 resume，复跑原生全量及实际 sdist→wheel 源码外默认/MCP consumer。
- [x] 2.3 TypeScript：生产 Journal 的 hot/full 旧 head 碰撞、同批摘要事实、旧 payload、rewind 与独立 cold 核对；仅增测试，无运行时修复。
- [x] 2.4 Rust：原生同值 node 重采样资源反例修复；full/hot/cold、旧 Arc、后继、rewind、append 故障与实际 crate 消费核对。
- [x] 2.5 父级完成共同 HTTP/workflow/timeline/Journal 检查与交叉审查后统一归档；D-J03/D-J04 单独保留。


## 2026-10-27 验收证据

Python 新增 23 项，原生全量 252 项及实际 sdist→wheel 源码外默认/MCP 消费通过。TypeScript 相关 53 项、全量 251 项及类型检查通过；未修改 runtime。Rust 默认 124/MCP 129、examples/fmt、crate 源码外默认3/MCP4通过，修复与证据见 [Rust D-J02](../../../../../rust/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/tasks.md)。独立同行审查复跑 Python 23 项无 D-J02 阻断。

共同 HTTP 13、workflow 15、timeline 4、Journal 6 组三语言一致。受控模型、存储故障和进程 SIGKILL 均沿已有 fixture；不新增真实 provider/IAM/远端业务 MCP 或主机断电验收。TypeScript 既有 loop HTTP 测试曾瞬时读到 working，独立3/3与随后未改代码全量251/251通过；没有修改其等待或判定根因，详见 [TS 记录](../../../../../typescript/docs/timeline-branches.md)。

D-J02 只关闭重复旧节点导致的重绑定。无 node 写入的 [D-J04](../2026-10-27-freeze-head-local-source-lookups/proposal.md) 与 [D-J03](../../../../../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/proposal.md) 保持未实施、未归档设计。

本轮刷新 Python/Rust 分发包并核对四个 SDK 归档的 81 个运行时/构建文件与源码一致；cargo clean 释放项目 4.5 GiB，保留锁文件、分发包与全局缓存。
