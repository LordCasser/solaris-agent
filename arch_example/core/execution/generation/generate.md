# generate.py

执行一个已接纳输入，准备请求并验证完整结果。输入是冻结的输入、绑定、期限和回调；输出只在结果正常结束且 `readOutput` 验证成功后提交。它独立于定义文件，因为定义描述静态能力，执行拥有本次请求的期限、预算与恢复位置。超预算、截断、意外工具调用、校验失败或取消都不能作为成功输出；重试沿原请求和剩余额度，不制造第二个业务输入。调用链依赖 session 的接纳/提交及 core sampler，结果被 session 查询和 HTTP 读取。对照 [session-service](../../../../openspec/specs/session-service/spec.md) 的持久接纳/恢复，以及 [model-catalog](../../../../openspec/specs/model-catalog/spec.md) 的冻结模型身份。

## 边界示例

网络断流后可以有第二个 attempt，逻辑工作仍是同一条已冻结请求。模型返回的 SQL 只有经宿主输出校验并提交后才能作为完整结果交付。

[所属模块](README.md) · [示例文件](generate.py) · [相关现行合同](../../../../openspec/specs/generation-channel/spec.md)
