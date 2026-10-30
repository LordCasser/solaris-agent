# 设计

activity snapshot 与增量从已有 Journal 事实派生，并以同一已提交边界作为快照游标和事件位置；进程重启后可由原记录重建，不维护第二份状态账本。session 级查询/观察覆盖该 session；conversation scope 仅收窄投影，不改变授权或父级收尾。

投影区分 conversation 及其 parent、请求/输入、工具调用状态和最近提交时间，不公开业务无关的角色标签。直接 generation/request 可没有 conversation，必须明确表示该请求无 conversation 归属，而非伪造一条 conversation。tool status 至少区分未派发/未执行、执行中、成功、确定失败、取消和外部结果未知；摘要可带 callRef、工具名、时间及参数摘要，参数/结果值只能走现有 `read_tool_value` 当前授权检查。

现有 workflow 进度稳定路径为按 requestId 查 input 后读取 `.progress`。该读取在 session 完成后仍返回最后一次已提交进度；不新增累计进度账本或替换进度所有者。所有快照、增量和受控工具值交付都遵循当前读取权，观察不启动/恢复工作。

实现细节分别链接 [TypeScript](../../../../typescript/docs/README.md)、[Python](../../../../python/docs/README.md)、[Rust](../../../../rust/docs/README.md)。

## API 与事件形状

复用既有观察基础设施。TypeScript/Python 扩展 `session.watch`：提供 requestId 时保持原输入观察，不提供时观察 session，可选 conversationId 收窄范围；Rust 用原生 `watch` 与 `watch_activity` 薄入口区分两类流，HTTP 的范围与字段相同。两个 scope 不叠加。`session.activity` 接受同样的可选 conversationId。HTTP 对应 activity/events 的 conversationId 查询参数；不存在的 conversation 返回 conversation-not-found/404，非法或混合 scope 返回 invalid-activity-scope/400。无需新增独立观察状态机。

session 事件使用 `{type:"snapshot"|"activity",sessionId,commitSeq,conversations,requests}`，即首份快照及随后提交后的当前投影。首版允许提交后发送完整投影，commitSeq 是原 Journal 位置；它不是新的连续事件编号，不承诺每个 token 或每个 Journal 提交都生成一条活动事件。工具变更另发 `{type:"tool",sessionId,commitSeq,conversationId,turnId,callRef,name,status,startedAt,endedAt,argsDigest}`；无已保存时间时用 null，不伪造执行时间。argsDigest 为原 rawArguments 字符串 UTF-8 字节的 SHA-256 十六进制摘要，不携带正文；不重排或重新序列化参数。无需为事件另造 artifact；完整值使用原 callRef 与受控读取入口。

activity 对有 timeline 的 session 投影当前分支头可见记录，不把废弃分支的调用显示为当前活动；旧 input/工具值仍通过既有固定身份的历史读取路径查询。分支变化时重新提供当前投影，不能跨 rewind 混合两条分支。

loop 使用当前活动轮的记录；等待下一轮时保留最近完成轮的活动，尚无轮次则为空。新轮到来时提供该轮投影，不把历史轮的 conversation/request 累积成当前活动。历史轮仍由原 input/usage/工具事实入口读取。

conversation 的 status 表达 idle、working、blocked、completed、failed、cancelled；activity 表达 idle、model、tool、waiting。modelCalls/toolCalls 使用该 conversation 当前 turn 的已提交计数；新 turn 自然重新计数，不能冒充累计计费。没有 turn 的根会话 turnId 与 lastEventAt 可为 null。request 项至少含 requestRef、purpose、status、conversationId（无归属为 null），由原请求和 attempt/停止/结果投影；等待派发和外部结果不明不能当成已完成。

running 只表示当前进程仍持有该调用的执行资格。已记录可能派发但没有结果，且原进程/调用已退出时显示 unknown；不能在冷打开后把死进程的工具仍报为 running。复用既有任务/调用所有权区分临时运行态，不为此维护另一份持久记录。冷重建保留调用身份、计数与已提交结果，运行资格的变化如实反映。

request.status 使用 pending、running、completed、failed、cancelled、unknown；尚未登记 attempt 的请求为 pending。它描述该模型请求的事实：原 result 已提交则为 completed，即使所属业务 input 后来取消，也不抹掉已接受响应；没有 result 时才沿原 request/所属 input 停止、不可重试错误、当前运行资格判定。旧 turn 的未完成 request 不能借主 conversation 新 turn 的 job 显示为 running。tool 的事实 succeeded 在活动摘要中统一映射为 completed，其他状态保持 not-executed/failed/cancelled/unknown 的原含义。

初始工具状态在同一订阅边界抓取后逐项交付，不挤入实时增量队列，避免长历史正常重连被误判为慢观察者。后续工具变化比较排除 commitSeq 等事件封套，仅实际状态、身份、时间或摘要变化才发送工具事件。新工具调用在首次派发事实同批保存 startedAt（SDK 开始派发的时间），旧记录无此事实时才为 null；不得把结束时间或读取时钟倒填为开始时间。

现有 `tool_facts`/`read_tool_value` 扩展 interactive 使用 `{requestId,conversationId}` 定位实际会话调用，workflow 保留 `{requestId,investigationRef}`；两者互斥。游标固定原 input、conversation 和提交截点，不用当前 root 或最新 input 替换旧查询。授权仍来自该 input 原绑定中的工具来源与当前 read 权限。活动摘要不改变原工具事实读取接口的有界规则。

公开工具事实增加真实 conversationId；workflow 继续返回其真实 investigationRef，interactive 不构造占位 investigationRef。read_tool_value 使用相同的 scope 选择与原 callRef，不能只凭 callRef 跨 input 或 conversation 读取。
