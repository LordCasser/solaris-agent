# model_catalog.py

输入是逻辑 `providerId/modelId` 与该 provider 的模型表；输出为唯一模型定义，包括 wire model id、context window、最大输出等能力。request preparation 与配置校验使用它，Chat Completions 只消费解析后的部署字段。逻辑身份和 wire 名称拆开，允许供应商部署名不同而保持稳定调用身份；不存在的精确条目应在请求派发前失败，不能降级成同名模型。

## 边界示例

两个目录模型可能映射到同一 wire 名。接纳、授权、用量仍按原 provider/model 身份判断，不能从供应商回显的名字反推宿主选项。

[所属模块](README.md) · [示例文件](model_catalog.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
