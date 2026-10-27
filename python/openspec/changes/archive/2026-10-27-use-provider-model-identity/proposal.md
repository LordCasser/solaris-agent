# Python 单一 provider/model 目录身份

## Why

根 [模型身份合同](../../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/specs/model-catalog/spec.md) 要求以完整目录 key 固定选择与授权，不能从 wire 或响应模型名反推身份。

## What Changes

`create_agent_server(providers=...)` 替换原模型接入参数，角色 model 为精确字符串。目录 id 与可选 wireModelId 分离；角色快照锁定 provider，原请求的 model 保存 selected key，payload.model 发送 wire。当前授权沿完整 key，恢复核对原完整 provider 配置。没有双目录或旧选择形态兼容。

## Impact

迁移 Python 装配、协议、示例、测试、shared fixture 和实际包 consumer。初次发布前仍为 `0.1.0`；原格式卷离线保留，不补造模型身份或静默迁移。`SOLARIS_ENDPOINT` 仍表示共享示例的 base URL 环境变量，不是另一份注册目录。设计见 [本语言文档](../../../../docs/model-identity-and-usage.md)。
