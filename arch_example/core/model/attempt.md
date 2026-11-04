# attempt.py

输入是 requestRef、派发序号以及 endpoint 的最终完成/失败结论；输出是该次派发的终态与逐字段确认的 usage。sampler 在拿到凭证后创建它，usage projection 与恢复读取它。attempt 不保存原始凭证，也不把 delta 流复制成持久记录；临时预览与 request result 各有自己的生命周期。拆开后，流中断只影响当前 attempt，恢复沿原 request 已确认的 attempts 计算剩余次数，不覆盖旧 attempt。

## 边界示例

模型第一次发送被限流，第二次成功。两笔耗用分别归原 request 的不同 attempt；重建时不能只保留最后一次，否则会低估请求成本。

[所属模块](README.md) · [示例文件](attempt.py) · [相关现行合同](../../../openspec/specs/model-catalog/spec.md)
