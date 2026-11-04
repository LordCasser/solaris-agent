# provider.py

输入是宿主在部署期提供的 provider 定义；输出是协议类型、base URL、非秘密 credential reference 与模型清单。server/model catalog 使用它绑定 channel 配置，credential resolver 只拿 reference，不拿明文长期状态。与 `credential_resolver.py` 分开，是因为部署身份可保存在配置，而 secret 必须在每次派发时按主体临时解析。provider 缺失或快照不一致时不能临时改用另一部署。

## 边界示例

两个 provider 可以包含同名模型；应将逻辑模型与对应部署配置一起定位。即使 wire 路径相似，凭证引用和能力限制也不能从另一 provider 借用。

[所属模块](README.md) · [示例文件](provider.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
