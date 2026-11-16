# errors:错误合同

## 用途:

区分 SDK 内部可处理的服务错误与对调用方稳定的公开错误投影(code/status/details),以及模型协议失败的分类(ModelError),并集中登记全部公开 code。

## 架构位置与职责边界:

执行组件决定失败原因和是否可恢复,session 在原输入事实中保存需要恢复的失败;错误模块不拥有 attempt、ToolCall、授权状态或重试逻辑。职责详情见 [arch_example/errors](../../../../arch_example/errors/README.md)。

## 当前功能:

- `ServiceError`(code/status/details)与 `ModelError`(code/retryable/retry_after_ms/details)已可用;`ServiceError` 未显式给 status 时按 [util 错误码表](../util/codes.py)取值(未登记 code 回落 400)。
  - 授权三态:宿主回调返回 `True` 放行、`False` 抛 `forbidden`/403、其余(含 `None`,即当前无法确认)抛 `authorization-unavailable`/503;执行时授权不明不判失败,而由 session 落 blocked 检查点。
  - 公开错误的持久失败投影、`details` 约束内容校验未实现。

## 服务错误码(与 `util/codes.py` 一致,括号为 status)

- 声明与装配(400):`invalid-callbacks`、
  - `invalid-channel`、
  - `invalid-channel-id`、
  - `invalid-configuration`(公开配置面的形状、未知字段、未声明选择器或放不下宿主默认值的范围)、
  - `invalid-model`、
  - `invalid-models`、
  - `invalid-provider`、
  - `invalid-provider-id`、
  - `invalid-provider-url`、
  - `invalid-auth`、
  - `invalid-sampling`、
  - `invalid-limits`、
  - `invalid-instructions`、
  - `invalid-read-output`、
  - `invalid-output`、
  - `invalid-output-limit-field`、
  - `invalid-tool`、
  - `reserved-tool-name`、
  - `unsupported-provider`、
  - `unknown-provider`、
  - `invalid-delegation`(F7:delegation 声明形状/边界/target 配置缺 end)
- 输入与输出(400):`invalid-input`、
  - `invalid-request-id`、
  - `invalid-session-id`、
  - `invalid-metadata`(create 的显式非 object metadata,持久化前拒绝)、
  - `invalid-change`、
  - `invalid-json`、
  - `truncated-output`、
  - `unexpected-tool-call`、
  - `unsupported-capability`
- workflow(F6,400):`invalid-workflow-call`(稳定 key 形状非法、配置名未知、句柄在其 advance 之外或输入已收束后使用、按 callRef 读取不存在的事实)、`missing-end-schema`(无 end schema 的配置被用于调查,模型调用前拒绝)
- 委派(F7):`conversation-forbidden`(403,跨 session/跨归属树/未知 ID 的观察、通信与非直接 child 的取消,或材料 read 授权被拒;后者 details 为 `{constraint:"material-read", conversationId}`,不含正文)、
  - `observation-too-large`(400,省略 ids 时直接 children 超过 100)、
  - `wait-deadlock`(400,等待环,details=`{constraint:"wait-cycle",conversationId,targetConversationId}`)、
  - `target-finished`(409,send 的目标已终结)、
  - `delegation-target-not-allowed`(400,未声明的创建目标)、
  - `delegation-generation-limit`(409,代数越界)、
  - `delegation-capacity`(409,session 未收尾 child 达 maxChildren)、
  - `delegation-key-conflict`(409,同 turn 同稳定 key 更换 target/material)
- 授权与停止:`forbidden`(403)、`authorization-unavailable`(503)、`nothing-to-cancel`(409)、`loop-stopped`(409,loop 在首次接纳前已会话级停止后再 submit)
- 实现绑定(close-contract-gaps C):`implementation-incompatible`(409,恢复入口在绑定指纹与部署标识漂移时拒绝续行——settle 段照常收尾,门只拦续行;rebind 接受新部署后解除)、
  - `implementation-mismatch`(409,rebind 请求的 `implementationHash` 与当前部署标识不符,不误接纳并发更新)
- 状态与并发:`input-limit`(409)、
  - `queue-full`(429)、
  - `session-busy`(409,delete/rebind 遇到忙碌 session,不隐式取消)、
  - `session-closed`(503)、
  - `server-closed`(503)、
  - `volume-already-open`(409,`details={constraint:"storage-owner"}`)
- 存储:`corrupt-session`(503)、`storage-failed`(503)、`invalid-credential`(503)、`record-too-large`(413)
- History 读取(400):`invalid-branch-id`、`invalid-head`、`invalid-cursor`(公开字符串游标损坏、跨 session/读取种类/conversation 或显式参数冲突);非法 until/limit 沿用 `invalid-input`,物理消息/路径缺失仍为 `corrupt-session`。
- 路由:`unknown-channel`(404)、`session-not-found`(404,open/delete 目标不存在、未初始化或已移除)

## 模型协议诊断:

- `ModelError` 的构造参数仍是 `code`/`retryable`/`retry_after_ms`,另有正式的可选关键字 `details`(默认 `None`,类型 `dict[str, Any] | None`);它只描述该 `code` 已经表达的失败,从不参与选码。
  - 两处写入:流内 `error` 帧落到 `model-error` 时只写受控 token `{"upstream":{"type":…}}`(`type` 须匹配 `^[A-Za-z0-9_.:-]{1,64}$`,否则整体不写),
  - 不保留上游 `message` 或任何正文——provider 常把违规请求体抄进 `error.message`,
  - 这种散文无法可靠脱敏又不参与分类,
  - 见 [llm/README](../llm/README.md);
  - 只有 2xx 且不是 SSE、响应体又无法判定为 `{"error":{...}}` 时,协议层写 `details={status, code?}`(HTTP 状态,以及已读到的短 wire code)。
  - 后一种 `details` 不是 `ServiceError.details`,也不进 attempt 记录;正文不写入。
  - 缺省 Chat Completions 传输导入不到 `aiohttp` 时,
  - 协议在发送前抛 `unsupported-capability`(不可重试),
  - `details` 恰为 `{"capability": "chat-completions", "install"}`,
  - `install` 固定为 `pip install "solaris-agent[aiohttp]"`;
  - 这是第三条可持久的诊断,与上游 token 一样由 `public_diagnostics` 整块接受或整块拒绝,不携带响应正文。
  - 除此之外,首页列出的流内 `upstream` 之外的 ModelError 与非 2xx 可分类错误都不设 `details`。
  - 分类表见 [llm/README](../llm/README.md)。

## 公开 `retryable`:

- `ModelError.retryable` 是协议层对该次分类的判定,不落盘、不进 attempt 或终态记录;`Submission.wait()` 上的 `retryable` 由 `core.surface.views.model_retryable` 依终态 `code` 独立派生(数据表在该函数内,不复制到别处),两者不互相读取。
  - 只有模型协议判定写该字段:可重试桶是"没拿到可用答复"的三类——`transport`、`rate-limit` 与流在产出结果前中断的 `incomplete-stream`(true),其余模型协议码一律 false;期限、额度耗尽、恢复结果未知、工具参数/执行失败、授权、存储、会话损坏与宿主异常都不是对模型请求的判定,因此没有该字段。
  - 具体集合与判据以 `core.surface.views.py::model_retryable` 为唯一事实源,本文件不复制清单;`llm` 新增协议码时同步该表与枚举测试 `tests/test_retryable_table.py`。
  - 它只表示"再发同一请求是否有意义",不表示终态可原地恢复、远端副作用可重做,也不表示 SDK 已自动重试。

## 流内 `error` 对象(SSE 帧,非 2xx 路径不受影响):

- `error` 为对象且 `error.code`/`error.type` 命中 [llm/README](../llm/README.md) 的词表时按该桶归类,数值状态 401/403/429/≥500 回退 `_response_error`;
  - `api_error` 记为 `model-error`/不可重试(上游该 token 兼指瞬态与确定性的预算耗尽)并保留 `details.upstream.type`。
  - 未命中、`{}`、`error` 不是对象都是 `model-error`/不可重试,不落到非 SSE 未知对象的 `invalid-request`;自然语言 `message` 既不参与分类,也不进入诊断。

| 流内 `error` 形状 | 稳定码 | retryable | `details` |
| --- | --- | --- | --- |
| 命中 context / auth / 429 / ≥5xx 词表 | 同 `llm` 词表(`context-overflow`/`model-auth`/`rate-limit`/`transport`) | 同词表 | 无 |
| `error.code` 为整数或纯数字串且是 401/403/429/≥500 | 同 `_response_error` | 同左 | 无 |
| `api_error`、未知 token、`{}` | `model-error` | false | `{"upstream":{"type":…}}`(仅受控 token 且合法;否则无 `details`) |
| `error` 不是对象(字符串/数组/数字/bool) | `model-error` | false | 无 |

## 终态原因 code(持久化在 input 记录上,不作为 ServiceError 抛出):

- `deadline`(期限到达,failed)、
  - `internal-error`(驱动任务未预期异常,含 `Exception` 之外的主机回调失败,failed)、
  - `context-budget`(冻结请求的输入估算加输出预留超出目录模型 `contextTokens`,派发前失败;会话轮次会先尝试一次阻塞压缩(F10-2a),仍超限或本轮压缩已用尽才失败;余量与估算校正未实现)、
  - `stop-unknown`(取消/关闭在期限内等不到被放弃 attempt 的结算,该 attempt 以 failed/stop-unknown 记录,input 仍保留原停止决定或可恢复检查点)、
  - `tool-limit`(turn 内工具调用数将超出 channel `limits.maxToolCalls`,turn failed)、
  - `workflow-no-progress`(F6:一次 advance 调用返回时既未保存阶段也未完成,输入 failed,防无限循环)、
  - `model-limit`/
  - `tool-limit`(workflow channel 声明 `limits.maxModelCalls`/
  - `maxToolCalls` 时,单个调查的模型轮或工具调用数超出声明上限,输入 failed;
  - 委派 child 的 answer/summary/ask 计入它自己的 conversation,超出时该 child failed 而输入继续,与它发出的 ask 一致;
  - `tool-limit` 同时是 interactive turn 内 `limits.maxToolCalls` 越限的原因)、
  - `model-call-limit`/`tool-call-limit`(输入 selection 固定了同名额度时,整棵外部 submission 的逻辑模型请求或 ToolCall 超额;超额模型请求不冻结,超额工具批次保存为未执行后整单失败)、
  - `result-unknown`(恢复收尾:被打断的 input 或 workflow 调查以其收束);
  - interactive 的 discarded 终态(排队输入随主 turn 失败/取消被同批丢弃)携带原原因 code(取消级联为 `cancelled`,失败级联沿用主 turn 的失败 code)。
  - 另有模型错误码 `model-auth`、
  - `rate-limit`、
  - `transport`、
  - `invalid-request`、
  - `invalid-stream`、
  - `incomplete-stream`、
  - `model-error`、
  - `invalid-usage`、
  - `context-overflow`、
  - `model-output-too-large`、
  - `model-stream-too-large`、
  - `unsupported-finish-reason`、
  - `protocol-closed`、
  - `unsupported-capability`(缺省传输未安装 `aiohttp`;同一码也是服务错误,此处专指这次发送无法进行)经 `ModelError` 归类后同样落为 failed 终态。
  - 其中 `invalid-usage` 是 `llm` 适配层对单个 usage 事件的形状归一拒绝(负数/非整数/超精度/未知字段);`core/surface/usage.py` 对**已落盘**损坏记录的整次读取判为 `corrupt-session`(损坏兜底)。

- **工具 call 原因 code**(持久化在 call 记录 `error` 的 `code` 上,不作为 ServiceError 抛出;F5)。
  - `error` 为 `{code,message}`,message 固定 `Tool error: {code}.`;SDK 可判定的失败另存非空且可持久化的 `details`。
  - 不可持久化的 code 换成 `tool-failed`,不可持久化的 details 省略;收口批仍超限时记录只留 `{code}`,这次重试仍被拒就原样抛出。
  - 无 details 时回执文本与 message 同句,
  - 有 details 时回执是 `{error:{code,message,details}}` JSON:`invalid-batch`(end 与其他调用同批,整批 not-executed)、
  - `forbidden`(逐次派发授权被拒,not-executed 零外部调用)、
  - `tool-not-allowed`(名字不在冻结工具面内,not-executed)、
  - `tool-arguments-too-large`(原文 UTF-8 >1MiB 或 parse 扩展后序列化 >1MiB,not-executed 不派发、不写超限参数文件,P0-C)、
  - `invalid-arguments`(JSON 解析/schema 校验/parse 转换失败或 read_artifact 越界参数,F7 另含委派工具参数的未声明字段/非法 key/超长 material/content/非法 ids,failed 不派发)、
  - `tool-failed`(宿主 execute 抛出非 ServiceError 异常)、
  - `invalid-tool-result`(返回值非 JSON)、
  - `invalid-tool-projection`(toModel 失败或返回非文本)、
  - `artifact-not-found`(artifactRef 未知或内容寻址不符)、
  - `storage-failed`(artifact 写入失败);
  - F7 委派工具的 `conversation-forbidden`/`observation-too-large`/`wait-deadlock`/`target-finished`/`delegation-*` 同样以单工具 failed 回执落地(失败 details 进入 call 记录与回执文本),deadline/授权不明/存储错误沿原执行链传播;
  - 异常收束(`cancelled`/`result-unknown`/失败 code)用于闭合 running 调用(failed)与未启动调用(not-executed)。

## 文件

- `__init__.py`:包入口,再导出两类错误。
- `service_error.py`:公开服务错误;status 缺省取自 util 错误码表。
- `model_error.py`:模型协议错误分类(拷自 python_old `errors.py`);`ModelError(code, retryable, retry_after_ms, *, details=None)`,流内 `error` 帧与 2xx 非 SSE 的分类结果各自带着自己的有界诊断。

## 共同合同:

[根 openspec](../../../../openspec/) · [session-service](../../../../openspec/specs/session-service/spec.md)(结构化服务错误、有限取消与关闭)
