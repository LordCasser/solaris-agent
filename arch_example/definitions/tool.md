# definition.py

输入由宿主提供的名称、JSON schema、解析/执行回调、可选 `to_model` 和重放特性；输出是注册用的稳定 spec 与不可持久化的 callback 引用。registry、configuration 校验和 dispatch 使用它。定义与一次授权分开，因工具“已注册”不代表当前 channel 或主体允许执行；改 schema 会影响新冻结请求，旧响应仍必须按原 schema 验证。

## 边界示例

同一工具的可见 schema、参数解析和调用合同要能追到实际部署定义。改变业务参数语义时需要核对实现绑定，不能静默解释旧 call 的准备快照。

[所属模块](../core/tool/README.md) · [示例文件](tool.py) · [相关现行合同](../../openspec/specs/tool-conversations/spec.md)
