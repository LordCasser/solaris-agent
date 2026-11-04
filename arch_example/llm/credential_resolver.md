# credential_resolver.py

输入是已认证 principal、provider 的 credential reference 与派发时点；输出是仅供本次连接使用的认证值。sampler 在取得派发资格后调用它，协议 adapter 使用结果发请求。将它与 provider 快照分离，避免 secret 落入 journal、冻结 payload 或错误 details。解析失败时 sampler 将原请求置为 blocked 并返回；此路径发生在 attempt 登记之前，也不会访问模型端点。成功解析的凭证只供本次请求使用，不进入 request、attempt 或错误详情。

## 边界示例

当前 Python 先按主体和 credentialRef 取 secret，失败进入 credential-unavailable 的 blocked 路径，之后才可能登记 attempt。能读取原结果的查询不应为此重新取凭证。

[所属模块](README.md) · [示例文件](credential_resolver.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
