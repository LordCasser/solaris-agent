# options.py

描述 data directory、channel/provider/tool 注册、授权/凭证解析及容量限制。输入是宿主配置，输出是待验证的配置值。它独立于运行句柄，避免 mutable runtime state 混入静态部署参数；缺失实现身份、重复注册或非法容量在启动阶段失败。实际 Python 使用关键字参数，Rust 有 `ServerOptions`，TypeScript 有 `ServerOptions`，不要求结构相同。

## 边界示例

工具注册表、provider 和回调来自部署。创建时复制应冻结的 JSON，而回调闭包仍归宿主；这决定了“换了一份配置对象”和“部署代码变了”的区别。

[所属模块](README.md) · [示例文件](options.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
