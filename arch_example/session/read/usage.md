# usage.py

在固定快照中定位可见范围内的原 attempts，投影计量及分组；不调用模型、不补零、不因查询次数累计，也不按当前分支丢弃旧分支真实消耗。

## 边界示例

同一逻辑请求有两次实际 attempt，两次都属于统计范围；一次 attempt 的多次累计更新只计算其已知值。将范围换成当前活动 turn 会漏掉已结束的 child。

[所属模块](README.md) · [示例文件](usage.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
