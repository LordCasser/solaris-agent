# inputs.py

按 requestId 取原输入或在稳定 cursor 下分页列举；重复提交/读取指向首个持久输入。列表授权逐项生效，loop 的内部输入也不能因已枚举而泄露。

## 边界示例

同时有一个活动输入、一个排队输入和上轮终态时，用 requestId 找的是确定对象；latestInput 随时间变化，不能代替按 ID 核实原请求。

[所属模块](README.md) · [示例文件](inputs.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
