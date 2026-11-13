# 2. 服务接口

本章描述应用适配层的共同目标。**SDK 本身只交付进程内原生 API**；HTTP 路由、认证与部署归使用方，本仓库只在各语言 `examples/` 里提供可复制修改的参考交付层，形状见[参考交付层](../delivery-reference.md)，它不构成 SDK 的验收门。原生拼写见各语言公开入口，字段与可观察行为以[session-service](../../../openspec/specs/session-service/spec.md)、[timeline](../../../openspec/specs/timeline-branches/spec.md)和[配置合同](../../../openspec/specs/session-configuration/spec.md)为准。steer、interrupt、手动压缩、跨 session report 和 feedback 均未开放路由，不列入当前 API。

## 2.1 SDK

| 操作 | 当前语义 |
|---|---|
| create_session | 按指定 UUID 初始化归属、配置、metadata 与实现绑定；同 ID 幂等返回原会话，不覆盖内容 |
| open_session | 只打开已经初始化的会话；不存在直接失败，不创建空会话、不启动执行 |
| server.recover / session.resume | 宿主显式恢复已接纳工作；按停止、原期限、原实现和当前授权检查，不恢复进程调用栈 |
| submit | requestId 去重，持久接纳后调度；同 ID 返回原输入，不重新 parse 或替换正文 |
| find_input / list_inputs | 读取已保存输入与 progress；完成后仍可读取最终进度，不重算业务回调 |
| wait / watch | 等待原结果或订阅快照/变化；退出等待、关闭网页不取消业务 |
| messages / safe_points / rewind | interactive/workflow 按各自能力提供分支、安全点与显式续行；历史读取不启动执行 |
| configuration / configure | 仅在 channel 声明的候选值和上限内更新未来输入的默认选择，已接纳输入保持原选择 |
| rebind | interactive 在安全边界显式接受指定新实现；旧请求、来源和用量保持原绑定，不迁移 workflow checkpoint |
| activity / response / context / usage | 只读原活动、已接纳模型响应、冻结预算和 attempt 计量，不补采样或修复日志 |
| cancel / abort | 保存停止决定并有限收尾；loop 同时停止未来触发，不回滚远端副作用 |
| delete_session | 当前 delete 授权下只删除静止会话；忙碌拒绝，接受后旧句柄永久失效，同 ID 可显式新建 |
| close | 关闭当前本地执行与观察，保留检查点；server close 排空受控 I/O 后释放卷锁 |

此表以操作含义表示各语言 API，不要求方法拼写完全相同。TypeScript 的取消方法为 abort，Python/Rust 使用各自公开接口。业务代码只依赖包入口；Journal、内部记录键和私有投影不属于扩展 API。

create 与 open 的分工必须由调用方保持。持续业务记录的续聊使用 open；重新使用 create 不足以发现历史目录被误删。宿主决定何时首次创建，SDK 不另存业务 ID 映射或推测丢失原因。metadata 中的业务 ID 不具有唯一约束。

recover 固定扫描到的原会话对象，再在结构边界外等待授权并恢复；删除并同 ID 重建不会让旧 recover 接管新对象。新的恢复必须显式发起。create、冷加载、扫描和删除协作保护存储结构，长授权等待和任务收尾不持有全局结构门。

wait 的结果为 completed/output 或 failed、cancelled、discarded/code，可含错误 details；blocked 不是终态。它不额外返回一个保证存在的 turnId，输入身份和 turnId 从原 InputView 读取。已保存终态不因 resume、授权修复或 rebind 重新执行。

## 2.2 HTTP 资源和状态

以下路径均相对 `/channels/:channel/sessions/:sessionId`。认证来自宿主 authenticate，principal 固定为 namespace/id/scope；请求正文不自报归属或权限。

| 方法与路径 | 当前请求与结果 |
|---|---|
| `GET /channels/:channel/sessions` | limit/cursor 分页列举当前主体可读会话 |
| `PUT` 会话根路径 | `{metadata?}`；首次201、同ID200，返回会话视图 |
| `GET` 会话根路径 | 已保存状态、implementation、metadata、capabilities及适用的branch/loop投影 |
| `DELETE` 会话根路径 | 静止删除204；无正文 |
| `POST /inputs` | `{requestId,content,branchId?,mode?}`；首次202、重复200；当前交互mode仅followUp |
| `GET /inputs`、`GET /inputs/:requestId` | 分页列表或单项InputView，包括原输入progress与已保存output/error |
| `GET /inputs/:requestId/events` | 原输入的snapshot/progress/result；interactive附带message/delta与partial清除 |
| `GET /events` | session活动SSE；可选conversationId限定实际对话范围 |
| `GET /activity` | 原活动快照；可选conversationId，不读取无关对话正文 |
| `GET /responses/:requestRef` | 已接纳模型结果text/blocks/stop/model等；未接纳时404 |
| `GET /context?requestRef=...` | 该原请求冻结的窗口、输入估值、输出预留、headroom和remainingInputTokens |
| `GET /usage` | 可选requestId、investigationRef；原attempt用量、覆盖率和model/purpose分组 |
| `GET /messages` | interactive公开历史；支持limit/cursor、branchId/head/untilCommit固定分页 |
| `GET /safe-points` | interactive/workflow安全点；支持branchId与分页 |
| `POST /rewinds` | `{operationId,pointId,expectedHead:{branchId,head}}`；首次201、幂等200 |
| `GET /configuration` | 允许公开的候选与当前默认选择，不泄露未公开指令正文 |
| `PUT /configuration` | `{values,branchId?}`；检查声明范围、当前configure授权及分支 |
| `POST /rebind` | `{expectedHead:{branchId,head},implementationHash}`；interactive显式接受新实现 |
| `POST /cancellations` | interactive/workflow携带branchId；interactive可带精确turnId；generation/loop沿原取消范围 |

interactive/workflow 新输入必须携带当前 branchId；workflow 分叉续行使用 `{requestId,branchId,continuation:true}`，不同时带 content/mode。精确目标的取消、rewind 和配置写入检查原分支，不把旧请求转向新分支。generation/loop 不接受 timeline 续行。完整 CAS、冻结分支和旧回执行为见[第16章](../runtime/16-timeline-branches.md)。

GET、messages、观察和用量查询不触发 resume、模型、工具、业务校验或日志截尾。JSON/SSE 使用 no-store；首次创建/接纳返回对应查询的 Location。SDK 工具事实和值分片有公开方法，当前没有对应 HTTP 工具事实资源或完整 transcript 导出。

错误统一为 `{error:{code,message,details?}}`。details 是用于来源或限制定位的有限JSON object，不包含参数/结果正文、凭证、私有路径或原供应商响应。401未认证、403拒绝、404未知、400非法报文/能力、409状态或分支冲突、413过大、415非JSON、429容量不足、503实现/授权不可用或关闭中；405附Allow。业务失败的输入查询仍为200，由status/error表达。

基础 read、归属和句柄生命周期先于按 requestRef 定位。完全拒绝基础 read 时，已知/未知ref均拒绝；基础 read通过后，具体模型/来源另行检查，未知404和请求来源拒绝403保留。授权等待后再次复核生命周期，删除旧对象后不能读取同ID新对象。

## 2.3 输入接纳、排队和明确中断

外部 requestId 是1–128个ASCII字母、数字、连字符、下划线或点，不能恰为`.`或`..`。loop保留运行时生成ID的前缀。sessionId 为限定格式UUID。HTTP写入使用JSON，当前adapter请求体上限128KiB；业务输入另受core限制，不能用更大HTTP上限规避输入约束。

重复ID先按原归属和当前读取权返回原接纳，不重parse、不以新正文覆盖。新输入才检查execute、类型名额、分支、容量、原期限与当前实现。提交确认后才能调度；连接失败不能证明未接纳，应以原ID查询。

interactive每项followUp独立启动一个turn，忙时有界排队，成功收尾后取下一项。失败/取消会按原队列合同discard尚未处理输入；它们没有回答，不复制前项output。无输入不自行启动新turn。steer、targetTurnId和`/interruptions`均未实现，不能靠输入文字或额外字段启用；未来设计另立change。

workflow只接纳初始输入或规定的分支continuation；generation失败后重新处理使用新session。loop由首个外部输入启动，后续由调度接纳，不接受外部补充。进度通过原requestId读取，不依赖latestInput恰好指向目标。

## 2.4 SSE、刷新和历史

输入观察与session/conversation观察是两个现有scope：前者的对象包含`type`与`input`，用于原输入状态、interactive主对话消息和预览；后者包含sessionId/commitSeq及原conversation/request身份，交付snapshot/activity/tool/delta。不能把两种事件形状混作一个固定InputView。

工具事件含callRef、name、状态、原conversationId/turnId、首次派发/结束时间和argsDigest；参数与证据仍通过有权限的tool facts/value入口读取。活动只投影既有记录，不额外采样或保存第二份工具总线。

真实reasoning_content保留为有序`{type:"reasoning",text}`块，普通正文为text块。session/conversation delta带requestRef、attempt、kind、blockIndex、sequence和身份；没有conversation的请求以null表示。reasoning不是伪造的思维链，也不把供应商signature或opaque字段展示成推理。

partial是当前进程的临时预览。retry、失败、取消和close后清除；重连先应用snapshot，不能把旧attempt片段拼进新回答。已接纳完整response和历史blocks可冷读，逐token历史没有永久补发合同。普通output/text不包含reasoning。

SSE在提交headers前完成初始认证/授权，后续交付继续核对当前身份与读取权；失权或权限不明关闭观察，丢弃未交付缓冲，不改业务状态。连接断开、wait退出和心跳都不构成取消。慢客户端按adapter有限写入路径退出，重新订阅取得新快照。

## 2.5 关闭、恢复与实现更新

session.close使当前执行资格和观察失效，保留原持久检查点；随后显式resume才可继续。server.close使旧服务所有句柄失效，等待受控I/O和资源收尾后释放OS卷锁；旧服务不能重新取得写入权。

implementationHash由可信宿主按channel提供，SDK校验并保存绑定。实现缺失或摘要不符时业务保持不可执行，授权读取原结果和通用取消仍按合同处理。更新代码不自动迁移旧历史；interactive的显式rebind只影响未来输入，旧请求、出生工具上限、事实来源和用量沿原绑定。workflow checkpoint迁移不在当前接口中。

运行时不会通过GET、重新登录、重复提交或新部署自动恢复。服务启动时由宿主选择调用recover/resume；已有停止和到期优先，持久写入不明先重新打开核对，不能靠旧内存状态补成成功。
