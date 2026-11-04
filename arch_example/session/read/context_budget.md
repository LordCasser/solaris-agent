# context_budget.py

从原冻结 requestRef 读取准备时的预算；上下文预算是请求事实，不按当前默认配置重新估算。

## 边界示例

用户问“这一次为什么触发预算限制”，应读取对应请求的已冻结估算和输出预留。用当前配置重新算可能改变数字，尤其是更换 provider 或 rebind 以后。

[所属模块](README.md) · [示例文件](context_budget.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
