# D-J04：冻结版本的来源定位不能优先使用全局 turn 索引

## Why

D-J02 独立审查发现不包含旧 node 写入的另一条基线路径：`history._accepted()` 优先通过共享 `indexes.turns` 查找原输入。新的 `input:alias` 复用原 turnId 时，全局映射改指新 key；旧 head 的 `View` 不包含该 key，原冻结 payload 和旧 Records snapshot 均抛 `KeyError`。full/hot 都接纳原批次，独立 cold 最终校验拒绝。

本 change 仅登记设计和复现，未实施、未归档。正常公开接纳由 runtime 生成新 UUID turn，不提供复用任意 turnId 的参数；复现使用内部 Journal 写集。它不依赖重复旧 node，因此独立于 D-J02。

## What Changes

后续应按固定 head 的记录版本定位来源，评估已有 `@turn:` 版本引用的使用边界及未绑定 head 的投影校验。完整/优化准备、发布后读取和独立 cold 必须一致；不能只禁止某个 alias 拼写或新增兼容开关。

## Impact

当前只确认 Python 共享 turn 索引优先的问题。没有运行时修复、公共接口或 schema 变化，保持 `0.1.0`。不宣称 D-J02 消除了全部冻结来源违规。
