# round.py

在到点后持久接纳一轮，创建隔离的 workflow 检查点并驱动至终态，再推进下一时点。输入是 loop 状态和原解析输入，输出是该轮记录及后续 `nextAt`。它依赖 session 的原子提交、workflow 的 `advance` 和显式恢复；同一 session 不允许重叠轮次，失败后等待下一个固定点，不立即重跑整轮。

## 边界示例

上轮调查中使用过 key “scan”，新轮允许同名 key，因为它有新的 submission 和 checkpoint。把两轮结果按业务 key 全局合并，会错读上一轮的成功。

关联职责：[channel/workflow/advance.py](../workflow/advance.md)。

[所属模块](README.md) · [示例文件](round.py) · [相关现行合同](../../../../openspec/specs/loop-channel/spec.md)
