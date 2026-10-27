# 统一 provider/model 目录身份

## Why

当前模型引用是 endpoint/modelId，目录 id 同时作为 wire model。若两个接入或两个目录项发送相同 wire 名，不能靠响应中的 model 判断授权与统计归属。用户要求参考 Grow，以 provider/model id 作为唯一模型身份组。

对应 [M-01 至 M-03](../../../docs/prd/model-usage.md)，承接 G-02、C-03，前置为已归档的 [add-multilanguage-sdks](../archive/2026-10-26-add-multilanguage-sdks/proposal.md)。[add-token-cache-statistics](../add-token-cache-statistics/proposal.md)依赖本 change；本 change 不依赖 rewind。本轮只做设计与 spec。

## What Changes

- 使用精确 `providerId/modelId` 目录 key，provider 接替现有 endpoint 的接入配置职责，不保留双注册表或别名入口。
- 允许目录 modelId 与 wireModelId 分离；模型选择、授权、冻结请求和统计使用选中 key，协议发送锁定 wireModelId。
- 每个模型请求固定 selected key，恢复继续核对完整原配置，而不是用当前目录重解析旧请求。
- 拒绝裸模型名、响应别名、默认 provider 回退和重复目录身份；三语言共同执行语义一致，SDK 类型按语言设计。

## Capabilities

### New Capabilities

- `model-catalog`：provider/model 唯一身份、精确查找、wire 映射与请求冻结。

### Modified Capabilities

- `generation-channel`：BYOK 配置改为 provider 与完整模型目录身份，保持接纳、授权及协议边界。

## Impact

这是初次正式发布前的破坏性配置/API 调整：替换 endpoint/modelId 选择形态以及对应 SDK 配置名，保持整体/包/schema `0.1.0`。新 `model-catalog@0.1.0` 尚未实现，不登记为已支持。实施时统一更新三语言装配、示例、消费者与协议测试；已有卷离线保留，不默认迁移或补造目录身份。

不增加模型协议、自动降级、订阅/OAuth、动态发现、价格目录、模型切换工具、重复 endpoint/provider 体系或通用路由层。wire model、显示名和调用实例 ID 各保留用途，不作为另一套模型选择入口。
