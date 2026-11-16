# core/context/prompts：上下文组装的文本资产

`prompts/` 存放提示词文本资产：foundation 固定围栏与 compaction 摘要模板（原 L2 sections 资产经评估不立项，未落地）。prompt 是数据不是代码——文案修改不触碰代码，资产与实现同包分发、单一来源。

## 架构位置与职责边界

职责参照 [arch_example/core/context/prompts](../../../../../arch_example/core/context/prompts/README.md)。该文档给出的分层与变更门槛：

| 层 | 资产来源 | 变更门槛 |
|---|---|---|
| L0 固定围栏 | foundation（guard、baseline） | 安全评审级 |
| L1 声明指令 | 由 definitions 的 channel/role instructions 提供 | 宿主自担 |
| L2 环境动态 | 无资产：评估不立项（术语保留为分析框架） | — |
| L3 历史投影 | context 核心：前缀/区间/摘要替换 | 冻结合同 |

占位（如 `{tools}`、`{targets}`、`{identity}`）没有填充方：`assembly` L0→L3 分层经评审判定不立项，上下文组装在 [../messages.rs](../messages.rs)，没有读取方把这些占位写进请求。资产只含文本，不含逻辑。

上一级职责见 [context/README.md](../README.md)。三语言从同一资产文件加载是 `arch_example` 记录的目标约束；Rust 树现已有 foundation 与 compaction 两组资产及其 `include_str!` 读取方，L2 sections 资产不在计划内。

## 当前功能

- 已拷入 L0 foundation 资产两份（F1）：
  - `foundation/baseline.md`（无工具围栏，generation 经 [../messages.rs](../messages.rs) 以 `include_str!` 读取）与 `foundation/guard.md`（材料隔离围栏，当前无读取方，随 L0 资产对一起搬运以保持三语言同源）。
  - F10-1 另拷入 `compaction/summary.md` 并由 [compaction.rs](compaction.rs) 读取，供 [../compaction.rs](../compaction.rs) 的冻结摘要请求作 system 消息。
  - 资产都从 [arch_example/core/context/prompts](../../../../../arch_example/core/context/prompts/README.md) 逐字节拷入，单一来源。
  - L2 sections 模板与占位填充不在计划内（`assembly` 分层不立项）。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`foundation.rs`](foundation.rs) | 两个 `include_str!` 常量：`BASELINE`（generation 使用）与 `GUARD`（暂无读取方）。资产文件见 [foundation/](foundation/)。 |
| [`foundation/baseline.md`](foundation/baseline.md) | 无工具固定围栏文本。 |
| [`foundation/guard.md`](foundation/guard.md) | 材料隔离围栏文本。 |
| [`compaction.rs`](compaction.rs) | `include_str!` 读入摘要模板并规范化（去首尾空行，内容逐字保留），供 [../compaction.rs](../compaction.rs) 作为摘要请求的 system 消息（F10-1）。 |
| [`compaction/summary.md`](compaction/summary.md) | 五节摘要模板与 `[ref:ID]` 引用约定。对应 [arch_example/core/context/prompts/compaction/summary.md](../../../../../arch_example/core/context/prompts/compaction/summary.md)。 |

[../prompts.rs](../prompts.rs) 声明 compaction 与 foundation 两个子模块；本目录不含 `mod.rs`。

[上一级](../README.md)
