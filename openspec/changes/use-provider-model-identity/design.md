# Provider/model 设计

## Context

设计草案，未实现。共同架构和 Grow 依据见 [17.2](../../../docs/design/runtime/17-model-identity-and-usage.md#172-唯一模型身份)。原生落点见 [TypeScript](../../../typescript/docs/model-identity-and-usage.md)、[Python](../../../python/docs/model-identity-and-usage.md)、[Rust](../../../rust/docs/model-identity-and-usage.md)。

## Decisions

- provider 承接现有接入配置；完整目录 key 是唯一可选择模型身份。providerId 不含 `/`，modelId 为第一个分隔符后的原值，查找不做归一化或候选回退。
- wireModelId 只控制传输参数，可显式覆盖，缺省为目录 modelId。两项共享 wire 名不意味着目录身份相同。
- selected key 随原请求冻结，attempt 引用原请求；统计不再反向猜目录，不复制一份可独立修改的模型归属。
- 配置快照仍固定协议、地址、认证引用、wire 映射、模型能力及实现身份。key 未变但配置变更时，原恢复检查仍生效；历史只读不要求当前目录存在。
- 本轮只建立未来合同，当前规格与运行时保留实际已实现状态；不提前机械替换全库 endpoint 文字。

## Risks / Trade-offs

完整目录 key 是部署内模型身份，不是跨部署厂商身份证明，也不是请求去重键。provider/model 的命名变化会形成新的统计分组；同 key 的配置版本变化仍保留各自锁定配置，不从响应别名推断版本。0.1.0 发布前直接切换新配置，不承担双入口兼容成本。

## Validation

未来验证同 wire 不同 key、同 provider 多个目录别名、含 `/` 的 modelId、裸名/大小写错误、配置热变更、授权撤销、摘要/重试归属、重启及实际包消费。设计审查与格式校验不代替上述运行验证，任务统一在 [tasks](tasks.md)。
