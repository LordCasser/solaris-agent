# 开放 Chat Completions 网关接入配置

部分 Chat Completions 兼容网关使用自有路径、API 版本查询参数、租户头或专有 API key 头。SDK 提供宿主侧声明，通过现有 Provider 目录和一次 HTTP attempt 接入。应用继续用 `provider/model` 选择模型。

本增量覆盖精确 URL、query、静态 header 及现有单凭证认证的自定义 header 名。协议扩展注册、额外独立凭证、Responses、Messages 与原生推理续轮分别验收。已有 `baseUrl` 和默认认证头继续可用。

共同配置合同新增可选字段，使用 `model-catalog@0.2.0`。只有完成三语言与分发包验收后才登记为已交付能力。相关验收见 [tasks.md](tasks.md)。
