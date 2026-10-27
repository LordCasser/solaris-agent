# D-J02：旧节点复写保留原路径与资源引用

## Why

核对 [Python D-J02](../../../../../python/openspec/changes/archive/2026-10-27-preserve-frozen-node-versions/proposal.md) 时，实际 Rust Journal 对照也复现同值旧 node 重绑定：证据已保存、outcome 未终结的 call 仍可被内部批次修改；同批重写相同 `timeline-node` 会重新采样该 call，让旧 head 的资源授权参数改变。完整校验、写集校验和独立冷重放均接受这个批次，旧 Arc 快照却保留原参数。公开 runtime 当前只创建新 node，也不在保存 evidence 后改写 prepared，复现入口是内部 Journal。

## What Changes

- 已提交 timeline node 的重复写入复用原 path/resources，不重新采样当前 call 或父节点索引。
- 相同 JSON 仍可提交，不同 JSON 继续由原不可变记录校验拒绝；不扩大 pending call 的一般校验范围。
- 通过实际 full/hot Journal、各自文件冷重建、旧 payload/快照、rewind 和失败不发布证明冻结边界。

## Capabilities

### Modified Capabilities

- `native-runtime`：Rust 已提交 node 的派生路径与资源身份。

## Impact

共同语义沿用根 [timeline 冻结合同](../../../../../openspec/specs/timeline-branches/spec.md)，本 change 只规定 Rust 机制。不改公开 API、HTTP、JSONL、schema、依赖或 0.1.0 初始版本，不新增持久索引文件。
