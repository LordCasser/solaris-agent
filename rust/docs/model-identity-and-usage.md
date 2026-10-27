# Rust：模型身份与用量设计

状态：仅设计，未实现。共同合同见[第 17 章](../../docs/design/runtime/17-model-identity-and-usage.md)，任务分为[模型身份](../../openspec/changes/use-provider-model-identity/tasks.md)和[用量统计](../../openspec/changes/add-token-cache-statistics/tasks.md)。当前 native-runtime spec 保留原交付状态。

## 目录与请求

在 `config` 及公开 SDK 边界用合适的 ModelKey 新类型或明确字符串表达完整目录身份，内部结构由实际消费决定，不为全部已有 JSON 记录提前建类型树。provider 替代原 endpoint 接入职责，查找精确 key；wireModelId 是锁定目录项的传输值。

冻结请求保存 selected key 与原配置引用。`protocol` 只发送 wire model；`Authorization` 使用完整 key，attempt 通过 requestRef 获取模型归属。不能因 serde/索引方便就用返回模型名覆盖 key，也不能删除原配置比较而只核对 key。整个 change 同步更新 ServerOptions、示例及外部 crate 消费，保持单一入口。

## Attempt 与数值

扩展已有 `attempt::Attempt` 承载五个可选用量及最终字段集合；可使用私有 enum/集合表示合法字段，在原 JSON 记录边界转换。移除一位 usageFinal 的写入语义，避免同时存一份可独立变化的派生 complete。

使用 checked_add 等显式检查，并约束到共同安全整数上限；u64 能保存更大数字不代表 HTTP 可精确交付。浮点、负数和 bool 不成为 token。最终确认依赖已保存或同批总量，非法事件整批拒绝；已确认值相同重报不降级，冲突不覆盖。

Chat Completions 适配器验证协议最终 usage 帧，映射 cache_write_tokens，仅标记实际报告字段。原采样任务保持对计量提交的所有权，结果失败不删除已确认字段；不给未知消耗补值。

## 共享快照上的投影

捕获 `Records` 根 Arc 和提交序号，纯函数在该版本上定位 requestId/调查并聚合；current loop 视图不是 session 总账范围。原业务输入、turn、轮次与 summaryFor 决定归属，byModel/byPurpose 各自是一份无重叠划分。

维持原 Tokio 状态所有权与 `StateGuard::blocking` 提交路径，不引入新的 usage actor/ledger。读取无需修改记录、修复尾部或在锁内执行授权回调。基础数字统计不遍历 evidence 正文授权或附件，仍复核 session 读取权与关闭代际。组排序按 UTF-8 字节，Option 数值缺失序列化为显式 null。

## 未来验证与清理

分别验证 provider 同名 wire 映射/恢复配置变化，及数值 final 合并、零/未知、分组比率、Arc 旧快照、loop 全轮、丢弃 future/关闭与写入竞态。沿现有实际 crate 消费流程验证默认及 MCP 构建，对抗证据写 [development](development.md)。全部运行验证完成后清理本项目 target，保留 Cargo.lock 和全局缓存；本轮未进行 Rust 构建。
