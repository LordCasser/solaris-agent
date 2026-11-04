# usage_confirmation.py

校验 attempt 的累计 usage 快照与 finalFields 更新；由协议适配/采样结果更新原 attempt，经 session commit 同批持久化数值与确认集合。单列是为了将计量正确性置于写入事实边界，不能由投影阶段猜测。

## 边界示例

若流内先报告估值，随后同一字段被明确最终确认，更新应落在同一 attempt 上；以后若与已确认值冲突，不能把两次报告相加或悄悄覆盖。

[所属模块](../surface/usage/README.md) · [示例文件](usage_confirmation.py) · [相关现行合同](../../../openspec/specs/usage-statistics/spec.md)

此处为写路径规则，数值与 finalFields 同批更新原 attempt；统计只读入口见 [usage](../surface/usage/README.md)。
