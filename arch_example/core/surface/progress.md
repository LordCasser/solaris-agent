# progress.py

从 input、停止决定和 channel 检查点投影当前阶段；上游是已提交执行状态，下游是 activity 视图。它描述当前可观察进度，不把内部 worker/timer 对象公开。

## 边界示例

workflow 展示最近一次被采用的 checkpoint 进度。某次调查工具已成功，并不意味着程序的下一阶段已经获准开始。

[所属模块](README.md) · [示例文件](progress.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
