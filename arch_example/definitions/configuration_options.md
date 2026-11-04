# configuration_options.py

声明宿主允许用户选择的配置面。输入是静态 channel 配置，输出是有限选项；独立存在可避免把任意应用字段误当成 SDK 可写配置。选值在 session 接纳边界冻结，见 [session-configuration](../../openspec/specs/session-configuration/spec.md)。

## 边界示例

例：宿主只开放两个模型，客户端提交第三个完整模型 key。这里描述可选面，session 在实际修改与接纳时按该范围核对，endpoint 不能替用户猜测相近模型。

[所属模块](README.md) · [示例文件](configuration_options.py) · [相关现行合同](../../openspec/specs/multilanguage-sdk/spec.md)
