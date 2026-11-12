# Tasks

## 合同

- [ ] 根 `conversation-delegation` 增补一条 Requirement：旧 child 记录的出生面未知时历史可读、新派发拒绝，并明确"缺失 ≠ 畸形"。
- [ ] 三语 `native-runtime` spec 记同一判据。

## 实现

- [ ] Python：`_birth_names` 区分缺失/畸形；`Child` 携带 `birthKnown`；派发入口拒绝 legacy child。
- [ ] TypeScript：同形。
- [ ] Rust：同形。

## 验证

- [ ] Python：构造"缺 `birthTools`"的 child 记录（真实 journal 前缀），断言 `restore` 成功、`find_input`/`messages` 可读、对该 child 的新派发返回 `unsupported-capability`；畸形记录仍 `corrupt-session`。
- [ ] TypeScript / Rust 同形用例。
- [ ] 三语全量绿。

## 记录

- [ ] `docs/implementation-matrix.md` 登记该兼容判据。
- [ ] 归档。
