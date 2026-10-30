# 设计

预算读取以已经冻结的具体 request 为单位：从其 provider/model 身份、模型配置、序列化后的输入和工具定义、max output 预留、headroom 派生当前检查值。窗口、请求估值、输出预留和 headroom 属于 request 准备时的预算事实；`remainingInputTokens` 表示 `max(0, contextTokens - reservedOutputTokens - headroomTokens - estimatedInputTokens)`，负值在发出请求前按既有 context-budget 路径处理。未配置/未知的 contextTokens 明示为未知，不猜默认窗口。

估值算法使用既有预算实现；现有 UTF-8/3 等启发式估算须标成 estimated，避免与 usage-statistics 的 provider 实际 usage 混淆。读取不发起 tokenizer/provider 请求、不触发压缩、不改变执行，也不累计 session 历史 token。对 queued input 尚未冻结的 request，不使用前一 request 的数值冒充下一请求的估值。

实现文档：[TypeScript](../../../../typescript/docs/README.md)、[Python](../../../../python/docs/README.md)、[Rust](../../../../rust/docs/README.md)。

复用 response 读取的原 requestRef/input/分支定位；rewind 与 rebind 后的旧请求预算仍沿原冻结快照解释，不受当前 activity scope 限制。已保存 estimatedInputTokens 直接读取，不用新 adapter 重序列化旧历史后重新估值。

SDK 用 `session.context(requestRef)`（各语言惯用参数拼写），复用 response 的定位/授权 helper；HTTP query 仅接受一次非空 requestRef，非法范围返回 invalid-context-scope/400，原请求不存在返回 request-not-found/404。读取不要求完整 model result 已产生，冻结后即可查询；未冻结的 queued input 不生成占位预算。
