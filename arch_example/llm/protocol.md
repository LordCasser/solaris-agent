# protocol.py

输入为冻结的单次 wire request 和本次解析出的认证材料；输出为有序标准流事件或协议错误。sampler 调它，测试/部署也可由宿主注入实现。它只负责一次发送与解码，不拥有并发许可、session 锁或重试预算，这些仍归 sampler；这样换协议不会改变 request/attempt 的持久化边界。

## 边界示例

远端返回一次限流错误，协议应结束本次发送并交回可解释错误。若库自动重发而上层未登记 attempt，就会把多次对外请求当成一次。

[所属模块](README.md) · [示例文件](protocol.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
