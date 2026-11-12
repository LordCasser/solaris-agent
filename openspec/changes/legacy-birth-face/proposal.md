# Legacy birth face: 旧 child 记录的出生工具面未知

## Why

`birthTools` 是「委派出生时冻结工具面」的落盘字段。现行实现在该字段**缺失**时抛 `corrupt-session`，三语一致
(`python/src/solaris_agent/core/conversation/delegation/child.py:823`、
`typescript/src/core/conversation/delegation/child.ts:182`、
`rust/src/core/conversation/delegation/child.rs:293`)。

问题在于这个判据把两件事混成一件：

1. **日志损坏**——记录自相矛盾、字段畸形、引用不存在；
2. **记录更旧**——写它的构建还没有这个字段。

下游实网复现:用本版本较早的构建写入的 7 个 pentest journal（103 MB、247 条 child 记录）在升级后**全部不可打开**,
`restore` → `adopt_children` → `_birth_names` 抛 `corrupt-session`,态势页退化。数据本身完好,
是**读取路径拒绝**,不是文件损坏。同一 `0.1.0` 版本内跨构建升级即丢失全部历史,这个代价不可接受。

`0.1.0` 未发布前规则允许破坏性变更,但"升级即历史不可读"不是有意评估过的破坏,而是把"旧"误判成"坏"。

## What Changes

把 `birthTools` 的**缺失**与**畸形**分开处理:

| 记录状态 | 判定 | 可读历史 | 新派发/续驱该 child |
| --- | --- | --- | --- |
| `birthTools` 存在且合法 | 正常 | 是 | 是(按冻结面) |
| `birthTools` **缺失** | 出生面**未知**(legacy) | **是** | **否** → `unsupported-capability` |
| `birthTools` 存在但畸形(非数组/非字符串元素/重复) | 损坏 | 否 → `corrupt-session` | 否 |

**不采用的方案**

- **回退到 `target` 当前声明面**:重新引入该字段存在的理由所要防的漂移——部署改过配置后,旧 child 的工具面会静默变化。
- **回退到当前 binding 全部可用工具**:等价旧行为,但旧 child 会拿到比出生时**更多**的工具,是权限面放宽,不只是数据兼容。
- **迁移时补写 `birthTools`**:补写值只能是近似(该 target 当前声明的 `tools` ∩ channel 当前 `tools`,前提是配置从未变过)。SDK 之后会把近似值当事实用,比"未知"更危险。

**保留的代价**:legacy child 只能读历史,不能继续推进。这与现状一致——`rebind` 首版仅开放 interactive,
workflow checkpoint 不隐式迁移,所以这些 workflow 会话本就不能继续推进;本变更是把"连历史都读不了"改成"历史可读、推进仍不支持"。

## Impact

- 公开行为:旧版本写入的 journal 在升级后**可打开、历史可读**;对 legacy child 发起新派发时返回 `unsupported-capability`(400)而不是会话级 503。
- 不改任何新记录的写入形状;不新增持久字段;不改变 `birthTools` 存在时的语义。
- 三语同形。journal 不跨语言互开,因此每种语言只需读自己的旧记录。
- `0.1.0` 未发布,不升 schema 版本。
