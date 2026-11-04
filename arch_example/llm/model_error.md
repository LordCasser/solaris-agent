# model_error.py

输入是 adapter 捕获的 provider 状态、有限错误分类及可公开信息；输出是供一个 attempt 保存的模型错误。sampler/retry 读取它，但它不直接执行重试。保持这一层独立可避免把某家 provider 的 HTTP 状态码传播到公开 session 行为；错误内容不得包含凭证，retry hint 也不能突破原 deadline 或次数上限。

## 边界示例

provider 拒绝认证与连接意外关闭有不同的重试条件。保留有限分类供 sampler 决定；不要把供应商响应正文或认证信息写进公开 details。

[所属模块](README.md) · [示例文件](model_error.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
