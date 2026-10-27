## ADDED Requirements

### Requirement: Rust 节点派生路径与资源身份固定

Rust 已提交 timeline node 的 path/resources SHALL 保留首次提交时的派生引用。重复同值 node SHALL 复用原 root，不重新采样当前父路径或 call；不同值仍 SHALL 由原不可变记录规则拒绝。候选准备、成功发布与逐批独立冷重建 SHALL 采用同一规则，遵守根 [timeline 冻结合同](../../../../../../../openspec/specs/timeline-branches/spec.md)。

#### Scenario: 同值旧 node 伴随当前 call 变化
- **WHEN** 内部批次重复写入旧 node 的相同 JSON，并修改原校验允许变更的未终结 call
- **THEN** 原 head 和后继 head 继承的资源授权引用保持首次提交时的工具参数；旧 Arc 快照和独立冷重建得到相同引用，不让主事实表的后续值重绑定旧 head

#### Scenario: 非法旧 node 或 append 失败
- **WHEN** 批次改写旧 node 的 JSON，或合法候选的文件追加失败
- **THEN** 旧路径、资源引用和已发布序号保持原值，不发布候选状态
