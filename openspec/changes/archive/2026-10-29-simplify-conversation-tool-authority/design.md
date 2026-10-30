## Context

channel 是 SDK 的公开服务单位；全局工具目录供多个 channel 复用。conversation 承担原 subagent 的上下文与执行，创建归属决定监督、取消和收尾，具名配置只是数据。

## Decisions

1. 用户工具统一从全局 registeredTools 解析。已注册 MCP 工具与 native 工具经过同一授权和证据路径。channel 选择名称，不复制工具实现。
2. session 快照保存 channel 工具上限并对显式选择求交；实际创建 conversation 时展开缺省工具，保持原输入配置冻结。输入选择只能在展开后的有效范围内进一步收紧。请求实际工具 schema 仍是不可变事实；不再保存一份可配置 modelTools。
3. 配置工具名必须有合法注册来源；已注册但在当前 channel 之外的名称可出现在 conversation 选择中，交集将其排除。系统保留名继续由 SDK 管理。
4. 系统生命周期工具及 end 由原执行条件注入；原代数、target、容量、owner/key、期限和停止检查保持。只读 planner 可创建具有另一组工具的已声明目标；子项不能通过模型参数改写上限或选择任意配置。
5. 材料保留稳定来源引用。校验引用真实性、原参数、来源和当前 read 授权；删除“来源工具名属于接收方可执行工具集合”的条件。撤销 read 权仍阻止接纳、消费、问答和结果交付。来源传播不降级为无来源文本。
6. configurations 是 workflow 具名生成/调查配置表；request 和 investigate 仍由调用入口确定执行结构。configuration.conversations 中的已声明 selector 保持原名称。

## Implementation

语言层沿用本语言的配置和持久记录实现，参照 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。仅重命名实际配置选择，不增加角色身份或权限账本。工具上下文的 configurationKey 是配置出处；generation 和 parentConversationId 是执行事实，不作为独立授权凭据。

## Validation

三语言分别验证省略、显式空、交集、未知工具、系统工具注入和 generation 无工具；受控模型先让父级执行 A，再创建仅能执行 B 的 child，并验证来源 read 允许时成功、read 拒绝时失败。ask/send、摘要来源、跨树控制、取消后迟到结果及冷恢复必须保持原边界。共同 runner 对照这些可观察结果，并以源码外分发产物验证公开 API。
