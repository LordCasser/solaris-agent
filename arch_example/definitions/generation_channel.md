# definition.py

`GenerationChannel` 的渲染、验证和输出读取合同。输入是应用回调及配置，输出是经校验可供 server/session 锁定的定义。独立存在是因为 schema 和回调身份属于部署配置，不能从一次模型响应推导。缺少输出校验或声明了工具能力的配置应在定义/启动时拒绝。真实合同见 [generation-channel](../../openspec/specs/generation-channel/spec.md)；当前定义入口见 [TypeScript channel definitions](../../typescript/src/definitions/channels.ts)、[Python config](../../python/src/solaris_agent/config.py) 和 [Rust definitions](../../rust/src/definitions/channels.rs)。

## 边界示例

以 NL2SQL 为例，parse_input 校验问题，render_input 形成模型材料，read_output 检查最终 SQL。SQL 方言和语法属于业务定义，工厂还能复用于其他单次转换。

[所属模块](../core/execution/generation/README.md) · [示例文件](generation_channel.py) · [相关现行合同](../../openspec/specs/generation-channel/spec.md)
