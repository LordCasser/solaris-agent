# D-J02：同值旧节点不能重绑定冻结版本

## Why

D-J01 对抗审查发现 Python 既有索引问题：`Indexes.prepare` 遇到已存在 node 的同值写入仍重建其版本 root。完整 validator 和优化 validator 都接受原 node JSON，但校验读取旧 root，发布却替换为新 root，导致旧冻结 payload 在提交后改变，冷重建又拒绝该日志。

这是 `5e979ff` 已有行为，不是 D-J01 热校验造成的差分。公开 runtime 当前只创建新节点，复现需要构造内部 Journal 批次。按架构债务隔离原则，本 change 只登记后续设计与验收，未实施、未归档；复现边界见 [记录](../../../docs/journal-candidate-validation.md)。

## What Changes

- 明确旧 node 身份与出生时版本 root 的绑定不可被同值重写改变。
- 后续评估重复同值记录应复用既有 root 还是作为非法持久批次拒绝，并使 prepare、publish、cold 采用一致规则。
- 验证原请求、旧快照、摘要来源与重建一致；不扩大公开 API，不新增持久文件。

## Capabilities

### Modified Capabilities

- `native-runtime`：Python 冻结节点版本的重复写入约束。

## Impact

仅定位 Python 内部索引。尚未证明 TypeScript/Rust 有同类问题，不据此修改其他语言；共同冻结请求合同不变。
