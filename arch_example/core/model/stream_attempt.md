# stream_attempt.py

输入是 endpoint 的有序 `delta`、`usage`、`result` 或错误事件；输出是临时预览更新、usage 确认和交给 attempt/result 层的终态信息。它被 sampler 消费，临时 delta 可用于活动预览，但只有终态 result 才交给 `result.py`。把流消费与请求准备拆开，endpoint 可以替换 wire 协议而不改变业务请求归属；原始 delta 不作为 attempt 记录保存。恢复不续接内存迭代器：已提交的 request result 直接复用；只有原合同允许时才以新 attempt 重发同一 request。

## 边界示例

attempt 1 的 reasoning 片段已被用户看到，但随后断流。attempt 2 有自己的序列；不能把前一次缓冲的半截工具参数接到这次流上进行派发。

关联职责：[core/observability/trajectory/preview.py](../surface/preview.md)。

[所属模块](README.md) · [示例文件](sample.py) · [相关现行合同](../../../openspec/specs/model-catalog/spec.md)
