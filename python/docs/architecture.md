# Python 原生运行时

Python SDK 将持久状态机放在一个 `asyncio` 事件循环中，由普通 Python 函数装配 channel、工具、授权与凭证解析。四类 channel 共享 session、日志、请求派发、停止和恢复；workflow / loop 的业务推进留给宿主 callable。共同功能和 HTTP 合同见[根规格](../../openspec/specs/)，本语言必须维持的实现边界见 [native-runtime](../openspec/specs/native-runtime/spec.md)。

## 数据与部署代码

[config.py](../src/solaris_agent/config.py) 的 `Channel` 和 [tools.py](../src/solaris_agent/tools.py) 的 `Tool` 是 `frozen=True` dataclass。它们分别保存 JSON 定义和 Python callable，避免引入容器、插件注册生命周期或可序列化对象图。`frozen` 限制字段重新赋值，不会递归冻结内部字典；装配后不应再修改这些定义。

`define_*_channel` 用关键字参数接收 Python 回调，把模型、材料、限制等配置复制为 JSON。server 构造时再复制 `Channel.config`、`Tool.spec` 和 provider JSON；之后宿主修改原定义对象不会改变已装配 server。`AgentServer` 的运行态与装配映射是单下划线私有属性，公开入口是工厂、session/submission 操作和 `close()`。`AgentServer._snapshot()` 将 provider、模型目录、工具定义和默认限制锁入 session；回调仍在宿主进程内，以 `implementation_hash` 标识原代码是否可用。Python 不能复制或冻结回调闭包，宿主仍负责其依赖实现和摘要。恢复不能用新默认配置替换旧快照。

| 边界 | Python 表达 |
|---|---|
| 配置、输入、检查点、结果、记录 | JSON 值及字典；SDK 方法名为 `snake_case`，协议字段保留 `camelCase` |
| channel 与工具定义 | dataclass 加 `define_generation_channel`、`define_workflow_channel`、`define_interactive_channel`、`define_loop_channel`、`define_tool` |
| 同步部署函数 | `parse_input(value)`、`render_input(parsed)`、`read_output(text, parsed)`、`initial(parsed)`、`progress(checkpoint)`、`parse_arguments(args)`、`to_model(data)` |
| 可等待部署函数 | `authorize(access)`、`resolve_credential(owner, ref)`、`advance(checkpoint, context)`、`execute(args, context)`；`invoke` 接受普通返回值或 awaitable |
| 模型协议 | 注入对象的 `stream(request)` 返回异步迭代器；当前采用鸭子类型，没有独立 `typing.Protocol` 声明 |

同步函数在接纳或提交路径执行，必须快速、确定且无外部副作用。授权、工具与 advance 虽可提供同步 callable，但这不会将阻塞工作移到线程池；宿主应使用异步客户端处理外部 I/O。模型适配只转换协议，不能自行推进 workflow 或追加业务 attempt。

## 状态所有权与任务

[core.py](../src/solaris_agent/core.py) 当前集中保存状态机和 SDK 对象，而不是按 TypeScript 或 Rust 的模块树拆分。

| 对象 | 职责 |
|---|---|
| `AgentServer` | 部署定义、provider、工具、数据卷、session 缓存及请求/工具容量 |
| `_Stored` | 一个 session 的日志投影、执行资格、worker、timer、恢复任务、临时正文和观察器 |
| `Session` | 绑定可信 principal 的公开提交、读取、取消、恢复和观察句柄 |
| `Submission` | 原 request ID 的接纳回执及 `wait()` |
| `WorkflowContext` | 一次 advance 的 checkpoint revision、稳定调用、save/finish 资格 |

一个 server 及所有句柄在同一事件循环使用。`_Stored.job` 对应执行 `drive()` 的 Task，`resuming` 合并并发恢复，`triggering` 和 timer 负责 loop 与期限唤醒；`asyncio.Event` 提供停止信号，epoch 让挂起的旧调用失效，workflow revision 限定一次阶段调用的资格。`asyncio.Semaphore` 及等待计数约束模型和工具容量；同一调查内工具批次仍串行。

每个 `_Stored` 以 `asyncio.Lock` 串行持久状态变更。接纳、停止、队列提升和执行提交先取得存储所有权，在锁内重读当前记录、epoch、停止、期限和 workflow revision，再构造批次；授权、模型、工具和 advance 等外部等待不持锁。旧调用不能把锁前构造的候选状态盲目排入写入。存储等待后需要启用 ready 或调度的路径重新检查执行资格，loop 恢复尤其如此。

四类 channel 只在实际推进处区分：generation 完成一次无工具采样及输出校验；workflow 反复进入宿主 advance，使用稳定 key 的 request/investigate；interactive 使用主 conversation 和持久 FIFO 输入；loop 复用 workflow 推进，并保存固定节拍及独立轮次输入。压缩选择、冻结历史投影和摘要验证在 [history.py](../src/solaris_agent/history.py)，压缩请求的生命周期仍由 `_Stored` 管理。

关闭使用任务取消、Event 和 epoch 失效，不等于业务取消。`AgentServer.close()` 通过共享关闭 Task 和 `asyncio.shield` 等待同一清理结果，先取消并清理 session 执行任务和 Journal，再关闭自建默认协议的 HTTP 客户端，最后释放进程内卷占用。单项清理出错也继续清理其余资源，保留第一个失败；注入协议由宿主管理，不自动关闭。阻塞回调会拖住事件循环，不能因为有异步 deadline 就认为它能被抢占。

## 异步文件操作与日志发布

[journal.py](../src/solaris_agent/journal.py) 采用标准库文件和 JSON 操作，以 `Path.open("a+b", buffering=0)` 打开无缓冲二进制文件。同步 `Journal.commit()` 仍可独立使用；运行时调用 `acommit()`：在事件循环共享不可变记录 root、验证写集及受影响引用不变量和编码完整批次，在线程循环写出全部字节，回到事件循环一次替换 `records`、`seq` 并发布内存验证派生状态。短写继续原批次，零进展或抛错进入 faulted，不发布候选记录；完整写后抛错也视为不明，重开以完整日志事实判断。`_Stored` 随后在循环通知观察器，线程不修改共享投影或观察队列。

候选及校验的结构、测量与剩余完整扫描见 [Journal 候选与校验](journal-candidate-validation.md)；冷重建继续逐批完整校验。

`_Stored.commit()` 通过独立 Task 持有已取得所有权的追加及发布，外层等待 shield，并在反复取消时先等待该 Task 完成，再传播取消。close 立即失效执行 epoch，取消本地执行并清理观察器，等待在途文件操作和存储临界区，再关闭 Journal、释放卷。因此调用方退出不等同于业务取消，也不会让已开始的写在新 owner 接管后继续。

首次打开以共享加载 Task 合并，Journal 回放在线程构造独立对象后在循环安装；修复线程只返回文件 handle 和快照。目录扫描及附件写读也使用 `asyncio.to_thread`，附件完成后仍须检查原 epoch 和工具权限才可保存日志引用。异步工厂在线程 resolve/mkdir，运行态构造和进程内卷登记仍在事件循环；直接同步构造 `AgentServer` 保留同步目录准备。JSON 克隆、提交校验和编码仍会占用循环，线程回放也可能受 Python GIL 影响，不能据此宣称硬实时隔离。

目录为 `<data_dir>/<channel>/sessions/<sessionId>/main.jsonl`；大证据在同 session 的 `artifacts/` 下，以临时文件写入后 rename，日志保存引用、长度和摘要。history 是不可变追加记录，请求保存前缀引用，避免每轮将全部历史复制进新的 request payload。JSON 克隆和候选记录表复制仍有成本，不能据此声称内存开销恒定。

只读 `Journal` 加载忽略末尾半行但不改磁盘；`repair_tail()` 在显式可写恢复时截去半行。完整批次损坏不能跳过。写入异常后 `faulted` 阻止继续提交，重新打开以完整日志事实恢复；旧内存不能确认成功。

确认成功前，完整批次已交给操作系统，不依赖 Python 缓冲在 close 时刷出。[真实 SIGKILL 测试](../tests/test_process_durability.py)覆盖接纳和结果确认后未 close 即强杀，重新打开保留原输入和已完成结果。当前没有逐提交 `fsync()`，该证据不扩大为内核故障或断电落盘保证。进程内 `_volumes` 拒绝第二个 owner，跨进程独占依赖部署保证。

## HTTP、模型与工具适配

[http.py](../src/solaris_agent/http.py) 的 `create_http_app(core, authenticate)` 返回 `aiohttp.web.Application`，同一 SDK 承担所有资源行为。它不是 ASGI 应用，当前没有 FastAPI、Starlette 或 Uvicorn 集成。认证属于 HTTP 宿主回调，授权属于 core；HTTP 本文和路径解析、状态码、SSE 心跳及断连清理由适配器管理。

`Session.watch()` 是异步生成器，使用容量 32 的 `asyncio.Queue` 保存提交时的事件快照，每次交付重新检查读取权，慢观察者结束后可按共同合同重连。HTTP 在首事件和权限检查完成后才发 SSE headers，心跳重新认证及检查读取权；连接结束时关闭生成器，释放观察器。取消本地 `wait()` 或观察任务不调用业务 `abort()`。

[protocol.py](../src/solaris_agent/protocol.py) 的 `ChatCompletions` 在第一次派发时创建 `aiohttp.ClientSession`，后续请求复用实例内连接池。`TCPConnector(limit=0)` 不另外引入 aiohttp 的默认 100 连接总上限，派发容量由 core 现有 `Permits` 管理。headers 和 BYOK secret 逐请求提供，不设置共享认证；`DummyCookieJar` 禁用 cookie 存储，避免模型服务用 Set-Cookie 将认证状态带入另一主体的请求。每次 stream 只发一次 POST，并在响应异步上下文内解析增量 UTF-8、SSE、工具片段、结束原因和 usage。成功、错误和取消均退出响应上下文，释放连接。

默认协议由创建它的 `AgentServer` 关闭；注入的协议、直接使用的 `ChatCompletions` 都由宿主管理，宿主先停止并清理 stream 消费，再 `await protocol.close()`。协议 close 通过共享 Task 幂等关闭客户端，关闭后不会惰性重开；关闭客户端负责释放池，不保证抢占任意消费者任务。当前实现 OpenAI 兼容 wire protocol，没有依赖或使用官方 OpenAI SDK。请求 attempt、原期限、重发额度与结果采用归 core。输入 token 估值按转换后 JSON 的 UTF-8 字节数除以 3 向上取整，是启发式值。

普通工具经过 JSON Schema 校验与 `parse_arguments` 后执行，证据先保存，再经 `to_model` 或默认 JSON 表达生成模型可见文本。`jsonschema` 使用 Draft 2020-12，schema 显式声明 draft-07 时使用 Draft 7；没有自建通用 schema 引擎。

[mcp.py](../src/solaris_agent/mcp.py) 在实际 bind 时导入可选 MCP 客户端，使用官方 `ClientSession` / Streamable HTTP 和 `AsyncExitStack` 管理连接。绑定时及调用前检查锁定 schema，凭证临时解析，执行沿原工具 deadline 和停止信号；默认包不加载产品客户端。

## 调查候选与已提交工具事实

workflow / loop 的调查 role 用 `end` 保存 object JSON Schema。SDK 将它随 session 配置锁定，在创建调查时加入本机 `end` 定义和 system 完成约束，并自动将它加入 `modelTools`。该定义仅进入 `investigate()`；无工具 `request()` 仍返回 `text`。普通工具和 MCP 映射均不能注册保留名 `end`。配置缺失在调查派发前报 `missing-end-schema`，非法 schema 报 `invalid-end-schema`。

`_Stored.tool_spec()` 按所属 role 取得锁定 end schema，仍沿同一个参数校验、当前 tool 授权、额度、执行登记、证据和配对路径。整个 batch 接纳后先检查 end 独占条件；混合或多个 end 的每个调用均保存 `not-executed/end-exclusive-batch` 回执，任何处理器都不会派发。有效 end 证据及配对成功后，调查在持久提交锁内复查自身期限后，移除 batch 并保存 `{status: "completed", callRef}` 终态；下一次 advance 直接取得原候选，不再调用模型。`_validate()` 校验此 callRef 属于同一调查、turn 和 submission，且指向非错误证据和已成功配对的 end；闭合调用不能改写。

调查正常文本停止且不含工具调用时，`_Stored.investigate()` 保留完整 `request.result`，先检查当前授权与调查较早期限，再在存储锁内复查原 request/turn、epoch、停止和期限，将非空 assistant 正文、固定 system 反馈及清除 `turn.request` 同批保存。空正文不产生 assistant 历史。反馈使用模型已有的 system 消息，属于运行时完成约束，不登记外部输入或工具回执；它与其他历史一起进入完整预算及原阻塞压缩路径。恢复若只保存结果则完成原纠正批次，若已保存反馈则直接准备或复用下一冻结请求。后续循环沿原模型、工具和 deadline 限制推进，持续遗漏 end 由原预算结束，成功 end 仍立即终结调查。

Python 调查结果是 `{status: "completed", ref, callRef, candidate}`；`candidate` 是 `ToolValue`，形状为 `{value: JSON}` 或 `{ref: {callRef, field, bytes, sha256}}`。`field` 为 `arguments` 或 `evidence`，end 候选使用后者。父流程通过同一 context 的 `tool_facts()` 读取工具事实，再自行 `save()` / `finish()`。这两个提交仍检查原 epoch、revision、授权和停止；调查成功本身不发布业务成功。

[facts.py](../src/solaris_agent/facts.py) 只投影原 call 记录中已收尾的调用。配对提交把稳定 `commitSeq` 存回原记录，查询以该序号固定边界，没有工具账本或全历史快照。每项包含 `investigationRef`、`submissionId`、`callRef`、`name`、`outcome`、`commitSeq`，以及存在时的 `code`、已验证 `arguments`、`evidence`、`isError`。`outcome` 区分 `succeeded`、`failed`、`not-executed`、`cancelled`、`unknown`；失败原因来自结构化字段，不解析模型或错误文本。未配对的证据暂不作为公开事实，显式恢复仍沿原工具路径收尾。

公开只读入口为 `Session.tool_facts(investigation_ref, request_id=..., until_commit=None, limit=50, max_bytes=65536, cursor=None)` 和 `Session.read_tool_value(investigation_ref, call_ref, field, request_id=..., until_commit=None, offset=0, max_bytes=8192)`。`WorkflowContext` 提供相同方法并自动绑定当前 request ID。调查引用必须属于该 session 的相应 submission；分页游标绑定 session、request、调查、原边界及最后 callRef。读取独立于 ready、模型、工具和 resume，终态重开也可读取。

事实页默认最多 50 项，允许 1–100 项；紧凑 UTF-8 JSON 完整页受 256–65536 字节限制。inline 上限为 `min(8192, maxModelOutputBytes)`，较小页会将 inline 值改为引用后再检查页预算，无法容纳元数据报 `fact-page-too-small`。大参数使用原 artifacts 存储，end 的大候选复用其参数附件作为证据；结果附件仍保留长度与 SHA-256。分段读取返回 `{text, nextOffset, done, bytes, sha256}`，text 是原 JSON 的 UTF-8 片段，可拼接后解码，单片最多 65536 字节且不切开字符。每次读取先检查知识来源，再逐调用检查该工具自己的 sources 与完整验证参数；附件 I/O 后再次检查，不因同 session、旧 ref 或原执行权限绕过当前 read 权。

## 需要单独处理的限制

现阶段结构适合一个进程和一个事件循环。文件操作隔离及待定提交所有权见[存储迁移 change](../openspec/changes/archive/2026-10-26-move-storage-off-event-loop/proposal.md)和[验证记录](validation.md)：慢盘不再占住整个循环，但默认线程池、GIL、同步部署函数和提交校验仍有实际容量与 CPU 限制。是否采用官方 OpenAI SDK、增加 ASGI 适配器或增加断电持久保证，须依据实际接入需要决定，并保留冻结请求、取消和发布不变量，不预建第二套运行时。

现有 `bounded()` 在超时或外层取消时向子任务发送取消并收集其最终异常，不等待任意部署回调完全退出，使忽略取消的回调不能无限拖住本地等待。epoch 和停止检查限定旧结果的采用资格；部署回调应遵守取消信号，外部副作用仍按工具的结果未知与安全重放合同处理。

受控故障测试、真实进程强杀与联调范围见[开发指南](development.md)、[本轮验证记录](validation.md)及[原生审查记录](../../docs/native-sdk-audit.md)。

## 父子 conversation 委派

共同语义见 [conversation-delegation](../../openspec/specs/conversation-delegation/spec.md)。workflow/loop 的父调查和 interactive 主 conversation 通过同一套内建 `conversation_create/observe/cancel/message` ToolCall 协调。`delegation.py` 负责归属、出生权限、任务与消息；`core.py` 保留原调查循环、模型许可、工具事实和串行持久边界。没有独立工作流调度框架。

每个 child 使用独立 asyncio Task 和停止 Event；`ContextVar` 绑定所属 conversation/turn，使局部失败只收尾自身子树。所有任务共享 session 的提交锁以及 server 的模型/外部工具许可。`observe(wait=True)` 挂起原工具调用，先取得变更 Event 再读持久状态；通知只负责唤醒。等待不占许可、不增加 attempt，也不新增 turn；父成功提交前以相同机制等待所属子项结束。

创建批次同时保存父归属、稳定 key、generation、单次 turn、父期限、出生工具上限和原 ToolCall 回执。普通工具取父级可授予集合、目标声明与当前授权的交集；后续恢复不能扩张上限。达到 maxGeneration 时不拼装创建 schema/目标提示，调用路径在授权之后及提交锁内重查。maxChildren 在锁内按活动子项事实计算。

send 将原 callRef 的独立 `inbox:` 接收事实与 accepted 工具证据同批保存，避免采样返回时旧 conversation 快照覆盖消息。inbox 的 sourceCallRefs 固定发送方闭合证据来源；接纳时用接收方出生工具上限检查，消费、后续模型执行和 ask 持续追溯当前读取权，防止有较多工具权限的 child 通过消息转交受限证据。消费将来源标记消息和 consumed 状态同批保存；终态也在同一锁内检查待收消息。公开 interactive 历史只投影 main 的消息，内部补充含 `senderConversationId`，不暴露 child 正文或 delta。传给模型时移除内部字段，正文保留来源与授权边界说明。

ask 冻结目标最近闭合边界的有效上下文，用独立无工具请求完成；目标即使正等待调用方也可回答。问答 request 归原发送方 submission/调查，purpose 为 `ask`，沿原模型许可、attempt 和 usage 投影；首次冻结问答同批扣发送方 modelCalls，恢复不重复扣额。原上下文的工具来源（包括已压缩来源与嵌套 ask）在读取及采用时重新授权，并受调用方出生工具上限限制。close 取消本地 Task，显式恢复从原创建事实、问答请求、未闭合工具和 inbox 继续。
