# 设计

provider adapter 应把实际收到的内容归约成有序的 typed blocks，例如 `{type: text|reasoning, text}`；不在协议层将所有内容压成一个 assistant 字符串。适用范围依据 Grow current 对 Chat Completions 的观察：只有协议字段明确承载的 reasoning 才能归为 reasoning。Responses、Messages 或自定义协议没有在本 change 内确认相同行为，不做猜测适配。

采样期间的块属于当前 attempt 的临时预览，SSE 只表达尚未接受的更新；重试、拒绝或 attempt 失败时按已有预览废弃边界清除，不能拼进下一 attempt。只有正常结束并通过现有 response 接纳/提交路径的完整 blocks 才持久化。提交中断则按现有 Journal 原子性恢复：要么没有接受该完整响应，要么沿保存的结果继续，不能产生半份历史。

reasoning 仅呈现 provider 实际给出的内容，不构造、补齐或推测 reasoning。summary、signature、encrypted/opaque 或其他非文本字段保持其原协议语义；首版不公开签名/密文、不将摘要冒充 reasoning，也不因未识别字段造文本块。SSE 临时块与历史完成内容共用 block 语义，但前者不会被客户端当作已持久结果。

实现细节链接：[TypeScript](../../../../typescript/docs/README.md)、[Python](../../../../python/docs/README.md)、[Rust](../../../../rust/docs/README.md)。协议依据仅限仓库已记录的 Grow current / Chat Completions 兼容性调研，其他 provider 必须另立证据和 change。

## 内容与事件

统一 block 为 `{type:"text"|"reasoning",text}`。相邻同类型片段归并为一个 block，类型切换则追加块，保留 adapter 的接收顺序。Chat Completions 单个 delta 同时有 content 与 reasoning_content 时，沿 Grow 的处理顺序先 text 后 reasoning；不同 SSE frame 的顺序严格保留。原 `text`/message.content 继续只表示展示正文，不把 reasoning 拼进最终业务输出。

模型 result、已提交 assistant message 和 attempt partial 保存同一 blocks 语义。delta 增加 `kind` 与 `blockIndex`，沿原 sequence、requestRef、attempt 定位；客户端收到 partial:null/新 attempt 时丢弃旧预览。仅实现真实返回的 reasoning_content；reasoning、summary、signature、encrypted 字段未经当前协议确认不作替代来源。普通仅正文的自定义 ProviderProtocol 可以沿原 text 表达，SDK 将其表示为 text block，不生成 reasoning。

已有 input watch 继续支持；session/conversation watch 也交付该 scope 中真实请求的 delta，覆盖并行子会话和没有 conversation 的直接请求。session delta 为 `{type:"delta",sessionId,commitSeq,conversationId,turnId,delta:{requestRef,attempt,kind,blockIndex,text,sequence}}`，无会话/turn 时对应身份为 null。session snapshot/activity 事件可附 `partials`，表示当前实际持有的 attempt 预览列表；重连后按此列表替换临时状态。它只在内存保留，失败/取消/retry/close 后移除，空列表表示清空，不形成持久 token 日志。已有 input 事件沿原 partial 字段表达同一清除边界。

session 的 activity 读取在有当前预览时也可附 partials；每项统一为 `{requestRef,attempt,conversationId,turnId,blocks}`，不重复正文或 chunk 序号。读取先固定原 records、活动与预览，再对该边界授权，不能在等待授权后混入新材料。SSE 的普通 delta 不再发送完整累积前缀；真实提交与预览清除才发送 activity。

input watch 保持 interactive 主 conversation 的正文流：partial 是 `{turnId,requestRef,attempt,messageId,text,blocks}`，delta 是 `{turnId,requestRef,attempt,messageId,text,kind,blockIndex,sequence}`。它不新增全局 partials 数组，子会话、ask、summary 及直接请求的内容只进入 session/conversation 观察，避免把不同正文塞进原 input 流。

generation 的 delta 同样只是未接纳的模型内容预览，不能作为业务 JSON 的部分结果；原 output 校验和完整结果提交合同保持。直接请求不为此创建假 conversation 或历史 message。已提交 interactive message 事件带完整 blocks；其他已接纳响应由 activity.requests 的 completed 状态及原 requestRef 定位 response 读取，不将业务 result.output 替换成原始模型响应结构。

现有 capabilities.textStream 继续描述 interactive 的 input/message 正文流；全 kind 的模型预览由 session/conversation 观察提供，不能用该旧字段判断 provider 是否提供 reasoning。是否展示 reasoning 以实际 typed blocks 为准，不新增展示开关或空面板。

全部文本块共同受既有模型输出字节上限约束，reasoning 不能绕过内存/输出预算。`session.response(requestRef)` 与 HTTP `/responses/:requestRef` 读取原已提交 response blocks，使 generation/workflow 的完整模型响应也可被授权读取，不能只在 interactive 最新 partial 中存在。此只读入口按原 requestRef 定位，不创建新响应实体或请求执行入口。历史 assistant 参与下一次 Chat Completions 请求时，若原响应有 reasoning_content，adapter 按原协议字段回送真实内容，保留工具调用续接所需语义；不把签名/密文当作正文。

requestRef 读取沿原 input/分支头定位，当前 activity 只显示当前分支不妨碍获准的历史响应读取。rewind 后不能将旧 ref 解释为当前 input 的请求，或因它不在当前活动投影而误报不存在；权限仍按原材料重新检查。

阻塞压缩的源 JSON 保留真实 reasoning blocks，但普通正文已经在 content 中，不重复序列化 text blocks；这只改变派生摘要材料，不改原历史。所有文本内容合计遵循现有 core 1 MiB 上限，Chat Completions 的原 wire 512 KiB 上限仍独立生效；两者都不能借 reasoning 绕过。工具回执发送给模型的 maxModelOutputBytes 是另一条限制，不作为模型响应上限。
