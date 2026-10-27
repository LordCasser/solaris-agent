# Rust provider/model 目录身份

## Why

实现根 [模型目录 change](../../../../../openspec/changes/archive/2026-10-27-use-provider-model-identity/proposal.md)，将接入配置与目录身份、wire 名称分别固定，防止相同 wire 名合并授权和用量归属。

## What Changes

- ServerOptions.providers 替代 endpoints，角色 JSON model 使用完整 provider/model 字符串。
- 复用原配置快照保存唯一 provider 配置，wireModelId 缺省为目录 id；请求出生保存 model key，payload.model 只存 wire 值。
- 所选身份、payload 与原 owner/purpose 不被后续更新改写；恢复仍比较完整 provider 配置及 implementation hash。
- 迁移 Rust tests、examples 和实际 crate consumer，无旧入口兼容或第二目录。

## Capabilities

### Modified Capabilities

- `native-runtime`：Rust 单 provider 目录、冻结 selected key、协议与授权边界。

## Impact

初始 0.1.0 的破坏性配置调整，不升包/schema 版本；旧配置不推断新身份。共同语义只由根 spec 定义。
