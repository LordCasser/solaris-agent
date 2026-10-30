## Decisions

沿既有响应codec扩展canonical内容为有序blocks和原toolCalls，text仍派生。纯工具响应存在toolCalls时也有内容可存，不再视作空响应。物理请求省略这些字段，冷重放先还原完整逻辑ModelResult再校验；内存Records/公开DTO保持完整，不增加内容缓存或执行账本。

assistant历史沿原responseRef还原toolCalls；ToolCall保存原responseRef和既有providerId，原始arguments按provider调用唯一身份还原。消息callRefs、callRef、name、conversation/turn/input归属与原结果逐一配对，不按同值参数猜来源。编码拒绝引用与内联值冲突，引用及artifact描述符随原事实冻结。loop及旧分支使用各自原快照。

parseArguments可能转换输入，解析结果不能用原字符串替换或在恢复时重跑函数。保留已有prepared快照，大值复用既有artifact机制并固定原call身份。小值继续内联，不为纯空响应或普通小参数创建无意义文件。IO失败不得伪装invalid-tool-arguments或模型网络错误；存储不明仍沿原停止边界，未提交文件不作为结果，工具未执行时不报告已执行。

执行参数按转换后的序列化字节检查既有maxArtifactBytes；超过上限统一记录tool-arguments-too-large和未执行事实，不以外置文件规避上限。原始参数和prepared分别固定，避免parse扩容把批次超限从rawArguments转移到prepared更新。

不通过增大1MiB批次、缩小512KiB wire或增加产品开关解决容量；同样输入与响应在三语言有同样可观察结果。具体原生编码、校验与IO管理见[TS](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。
