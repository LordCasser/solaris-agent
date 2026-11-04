# session_view.py

投影 session 标识、channel/kind、当前分支、能力、活动与实现兼容状态；向上供 SDK 调用方 返回公开摘要。内容按当前主体可见性裁剪，不暴露内部配置或执行状态对象。

## 边界示例

可以合法读取一个因实现缺失而 blocked 的 session 状态。返回只读视图不能顺带 load 模型、修日志尾部或重新准备执行。

[所属模块](README.md) · [示例文件](session_view.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
