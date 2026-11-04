# definition.py

主 conversation 配置及队列上限。输入为应用的 channel 定义，输出为 session 可冻结的静态声明；独立文件便于在创建 session 前核对输入策略与能力。非法 queue 上限或声明未启用的控制模式应被拒绝。共同合同为 [interactive-channel](../../openspec/specs/interactive-channel/spec.md)。当前入口： [TypeScript](../../typescript/src/definitions/channels.ts)、[Python](../../python/src/solaris_agent/config.py)、[Rust](../../rust/src/definitions/channels.rs)。

## 边界示例

把队列容量或工具选择改为部署默认值，已有输入仍沿接纳时的定义执行；展示 capabilities 时只报告实装能力，不能因为 steer.py 占位就让客户端启用按钮。

[所属模块](../core/execution/interactive/README.md) · [示例文件](interactive_channel.py) · [相关现行合同](../../openspec/specs/interactive-channel/spec.md)
