# public_error.py

把 service error 或已提交失败事实转换为公开错误形态。输入是异常或持久失败投影，输出共同 `{code,message,details?}` 及公开错误输出稳定 code/message/details;不携带传输状态——HTTP 状态码、SSE 错误帧编码由使用方包装层映射。它独立于执行错误构造，使 wait、query、HTTP 和 SSE 对同一已提交失败保持一致。错误详情只包含合同允许的数据，不能泄露 prompt、材料正文、密钥或任意内部状态。

## 边界示例

一项失败输入经 SSE 交付后再冷开查询，二者应保留同一 code/message 和已有 details。投影从原失败事实读取，不能用后来捕获的宿主异常消息替换持久原因。

[所属模块](README.md) · [示例文件](public_error.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
