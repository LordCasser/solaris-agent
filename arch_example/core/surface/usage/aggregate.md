# aggregate.py

在已授权且固定的 records snapshot 中按范围、模型和用途聚合原 attempts；下游返回 usage 读取视图。它只读、不重放 request、不展开正文，也不把各重叠 scope 小计相加。

## 边界示例

某次 attempt 未报告 output，汇总应保留覆盖缺口。已知零值与未知值会导致完全不同的成本分析，不能把缺失统一改成 0。

[所属模块](README.md) · [示例文件](aggregate.py) · [相关现行合同](../../../../openspec/specs/usage-statistics/spec.md)
