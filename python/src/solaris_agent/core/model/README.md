# model:模型请求生命周期

## 用途:

固定一次逻辑模型操作的归属、用途、模型、payload 与预算(request),记录真实调用尝试与用量(attempt),执行资格、许可、凭证、流消费与有限重试(sample)。

## 架构位置与职责边界:

重试不换逻辑 request、不刷新原期限;协议只发送一次,禁止隐藏重发绕过 attempt 计量;凭证解析失败进入 blocked。职责详情见 [arch_example/core/model](../../../../../arch_example/core/model/README.md)。

## 当前功能:

- 已实现最小子集——`build_request` 冻结 request 记录(目录 model 身份、wireModel、maxOutputTokens、两轴执行归属 `origin`(执行类)/`purpose`(采样角色)与 `owner`、messages、frozenAt,interactive 声明工具时另冻结 `tools` schema 列表)并返回唯一引用。
  - 调用方若持有输入上的 `selection`,先用 `selection.py` 换成该输入已选定的模型、额度、普通工具和 `skill:<id>`;`build_request` 本身仍不读 session 配置。
  - `origin` 与 `purpose` 相互独立(同一次执行类下可以是主回答、压缩摘要或内部 ask),各自由调用方按本次采样给出,本层不做取值集校验也不从一轴推导另一轴;
  - 声明 `sampling.maxOutputTokens` 时取它与目录模型上限的较小值,采样声明不会抬高模型输出上限;
  - 冻结的工具 schema 即该请求的工具面,模型伪造未提供的工具调用不得执行。
  - `exceeds_context` 是派发前的最小预算检查:目录模型声明 `contextTokens` 时,以 wire 输入(含工具 schema)序列化后 UTF-8 字节数除以 3 向上取整估算输入,加上请求的输出预留,达到或超过窗口即判定超限(调用方按 failed/`context-budget` 收尾);
  - 未声明窗口的模型不检查,余量与 usage 校正留待后续特性(会话轮次的阻塞压缩已在 `core/execution/compaction.py` 落地,它复用同一估算与判定)。
  - `pending_attempt`/`succeeded_attempt`/`failed_attempt`/`stopped_unknown_attempt` 构造持久 attempt 记录:执行层在发送前先登记 `pending`(含 number/startedAt),
  - 终态记录以同一 journal id 覆盖并补全 startedAt、正文/stop 或 error code;
  - 成功 attempt 携带 `toolCalls` 原始事实(供重放核对;P0-C:参数序列化 >64KB 时替换为与 call 侧同 digest 的 `{"argumentsRef":…}` 标记串,全文唯一存放处是 artifact 文件),
  - 取消/关闭等不到结算时以 failed/`stop-unknown` 补全,
  - 进程崩溃则留下 `pending` 作为"已派发但无观测结果"的事实。
  - `run_attempt` 用冻结 payload(含 tools)经注入协议发送恰好一次并取 result 事件:delta 事件不读,
  - usage 事件折叠为**累计快照**——`usage` 按字段覆盖、省略字段保留,
  - 该事件的 `finalFields` 并入同一 attempt 的确认集合(同一名字只计一次,缺省或不带 `finalFields` 的事件不清除既有确认);
  - 折叠结果随 result 事件返回,`succeeded_attempt` 把它与 `usage` 写进同一记录(空集合不写字段,缺省即"本事件没有新增确认")。
  - 确认只来自协议事件:result 的正文/stop、字段齐全或 HTTP 成功都不推断最终值。
  - **失败/取消/截断的 attempt 仍保留已观测计量**(usage-statistics `原 attempt 是唯一统计事实`):观测快照属于 attempt 而非 `_consume` 这一次迭代,
  - 所以流提前结束时已报告的字段仍在调用方手里——`run_attempt` 把终止它的异常带上该快照(错误对象类型与字段不变,快照在失败瞬间复制,被放弃的流无法再延长已产出的记录),
  - `failed_attempt(code, started_at, cause)` 从 cause 取回并按与成功路径同一规则折叠:有观测才写 `usage` 键、`finalFields` 非空才写(失败不新增确认,也不撤回事件已确认的字段——spec「输出断流但输入已确认 → 保留其最终确认」)。
  - **失败诊断**:同一函数把 cause 上允许暴露的 `details` 写进 `error`(`{"code":…, "details":{…}}`),
  - 过滤只经 `public_diagnostics`:接受 `{"upstream": {"type": <token>}}`(`type` 须匹配 `^[A-Za-z0-9_.:-]{1,64}$`;出现 `message`/`truncated` 或任何其它键、字段类型不符、token 不合法或空块都整体拒绝并返回 `None`),
  - 以及缺省传输缺失时那一条固定映射 `{"capability": "chat-completions", "install"}`(`install` 必须是 `pip install "solaris-agent[aiohttp]"`;多一个键或换一句安装提示即整块拒绝)。
  - 上游散文不进入持久事实:provider 会把违规请求体抄进 `error.message`,这种文本无法可靠脱敏,又不参与分类。
  - 2xx 非 SSE 的 `{status, code?}` 等私有形状一律按无诊断处理;无诊断时不写该键,也不写空对象。
  - `retryable` 不进记录。
  - 持久过的 details 原样通过过滤,供恢复时从 attempt 记录重放终态。
  - 一次跑了大半才被取消的调用因此仍计入 observed;`stopped_unknown_attempt` 原样透传 pending 记录里已有的 usage/finalFields,且不追加 `upstream`。
  - 等待可由输入的绝对期限有界:传入 `deadline_at` 时用 `asyncio.wait_for` 等剩余秒数,到期抛 `TimeoutError` 并协作取消在途流;调用方取消(`asyncio.CancelledError`)同样不被吞掉,停止决定因此能立即结束 attempt。
  - 凭证解析、授权与期限起算/派发前检查在 session 执行层。
  - usage 跨字段约束不在本层判定(wire 层原样转录协议所报,累计折叠按上述规则)。
  - F11 停止记账沿下述 Session 本地观测端口保存，ask 同样已接通。

## 完整响应 blocks(F11)：

- `run_attempt` 在完整流结束后统一校验最后一个 result 的 text/stop 与有序 blocks。
  - 仅缺省 `blocks` 时按实际 text 构造非空文本单块或空列表；显式 blocks 必须为 list，每项精确含 `type=text|reasoning` 与字符串 `text`，全部 text 项顺序拼接须等于 result.text。
  - 保留相邻同类块、空块、空白和 Unicode，不合并、丢弃或生成 reasoning。
  - 返回新的 result 与 blocks/list/dict，不修改协议事件；非法内容按 `invalid-stream` 退出，原 usage/finalFields 观测仍随 cause 保留。
  - `succeeded_attempt` 保存规范 blocks 的独立副本，直接调用缺省 blocks 时同样构造。
  - 本层不采用 Request.result、不添加 responseRef、不连接 Session.response 或历史/存储 codec。
  - 采用与 responseRef 已由 [execution/round.py](../execution/round.py) 接线，公开读取在 [session/response.py](../../session/response.py)；
  - 依据见 [F11 响应归属与采用](../../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-response.md#响应归属与采用)。

## 冻结预算依据(F11)：

- `build_request` 在 messages/tools 克隆后，
  - 用现有 `llm.estimate_input_tokens` 对同份实际冻结 payload 求值，
  - 将私有 `contextBudget={contextTokens,estimatedInputTokens,reservedOutputTokens,headroomTokens}` 附在原 request 中随原批保存；
  - 窗口缺失为 None，输出预留为实际 maxOutputTokens，headroom 固定 0。
  - 该元数据不进入协议 payload，不包含凭证或 usage，也不改变 `exceeds_context`、压缩触发及调度规则。
  - 压缩 source 的标记修订保留原预算，summary 使用自身 build_request 预算；replacement 调 `reestimate_budget` 保留原窗口/输出/headroom并按自己的新 messages 重估，不读取新 model 目录。
  - 旧请求没有依据时不补写、不从新部署推断。
  - 公开数值预算由 [Session.context](../../session/README.md) 消费已保存依据；model 仍只负责冻结；材料正文的 response/preview 授权在 [session/request_material.py](../../session/request_material.py)，不在本层。
  - 依据见 [原请求预算设计](../../../../../openspec/changes/archive/2026-11-10-rewrite-native-sdks/design-f11-surface.md#原请求预算的冻结依据)。

## Session 本地观测(F11)：

- 执行调用方在 pending 登记后以真实 `(requestRef,number)` 向 Session 取得 `AttemptObservation`，通过 `run_attempt(..., observation=handle)` 显式交给 model。
  - 句柄复用上述累计算法，usage/result 事件在观测当下折叠；原 `_consume` 资格通过后、真实 stream 开始时置 active，finally 结束本地活动，同一 handle 不能再派发。
  - delta 事件在同一消费点经 `observe_delta` 折入真实预览：记录 kind、blockIndex、text 与 attempt 内从 1 起的 sequence——缺 blockIndex 只合并连续同 kind 块、切换 kind 开新块、不跨 attempt 合并；
  - 非法已知字段按原 invalid-stream 失败语义结束流，不展示 opaque 字段。
  - 每个接受的 chunk 经 `bind_preview` 绑定的唤醒回调（Session 注入的本地事件，非第二总线）通知观察所有者；`retained`/`discarded` 保留资格标记由 Session 在提交扫描与 seal 时维护，seal 后或已丢弃的迟到 chunk 被忽略，冻结计量与已清除草稿不可复活。
  - Session 的原 terminal/直接缓存/stop-unknown 批从该 exact handle 复制 usage/finalFields，append 成功后同步 seal/remove；失败不丢 pending 或观测。
  - 有限等待期间、冻结前的新协议观测仍属于原 attempt；seal 后忽略迟到事件，不能修改已保存终态。
  - 冷开无运行态表，model 不持有 Session、不读 Journal，不为每次 usage 追加记录。
  - 独立模型调用未提供 handle 时只持本次局部观测，保留原 result/异常 cause 返回语义。

## S7 调用方资格端口：

- `run_attempt(..., qualify=None)` 可接受调查、其 child、直接请求及摘要/ask 所捕获的原 invocation 检查。
  - 检查放在 `_consume` 内、原 `seconds_until` 时钟读取和 `wait_for` 调度之后，紧邻实际 `protocol.stream`；回调关闭后不得首次派发。
  - 模型层不保存 invocation 状态、不另建取消机制；pending attempt 仍先登记，未能派发或迟到的旧调用由 Session 依原身份有限收尾。
  - 主 turn、普通 child 与 generation 缺省调用不受该端口限制，usage/finalFields 的原折叠规则保持。

## 文件

- `__init__.py`:包内入口,再导出 request/attempt 函数与内部 `AttemptObservation` 句柄、`public_diagnostics` 过滤(不增加 SDK 根公开导出)。
- `request.py`:冻结 request 记录构造与引用生成(采样上限取较小值、`origin`/`purpose`/`owner` 归属字段由执行层给出后原样写入)、私有 contextBudget 同批依据与仅供新 payload 重估的 `reestimate_budget`、派发前最小上下文预算判定。
- `selection.py`:派发前从输入记录的 `selection` 取出本选择器的模型、输出额度和普通工具,并给出 `skill:<id>`。
  - 不读当前显式层,也不读 skill 正文;旧输入没有该字段时保持调用方原来的绑定。
  - `main` / `generate` 才按预设 id 替换请求里的系统前缀。
  - `attach_sources` 把选定 skills 与历史中内部消息转述的 `sources` 去重保序写入请求 `sources`;`relayed_sources` 只读带 `sources` 的内部 user 消息(缺失按空集,形状损坏 → corrupt-session),因此转述来源随请求继续复核,压缩后的投影不参与(调用方传原始消息)。
- `skill_text.py`:`outbound(session, request)` 把冻结请求的 `skill:<id>` 来源按**持有快照的 session** 私有快照附到协议消息副本(冻结 request 的 messages 不变,目录也不再读取),不再做授权。
  - child 与调查轮次虽以各自 carrier 推进,发送时仍传所属 session:carrier 没有快照副本,skill 正文也不写到 child。
  - 来源授权是各发送点自己的步骤:`authorize_request_read` 在最后一次宿主回调之后按当前 `read` 检查请求的全部 `sources`(不只 `skill:` 前缀;空集合不询问宿主,拒绝→既有 forbidden、不明→既有 authorization-unavailable)。
  - round、ask、摘要与直接请求在登记 pending attempt 之前检查,因此被拒或不可确认的派发 provider 零调用,也**没有 attempt 记账**——没发生的发送不进入花费统计;
  - generation 在登记 attempt 前检查一次、登记后最后一次 execute 回调之后再检查一次,后一次拒绝先按原编号把该 attempt 记为 failed,provider 仍零调用、无 pending。
  - `authorize_skill_read`/`authorize_saved_skills` 保留给只关心已选 skill 的入口。
- `attempt.py`:`AttemptObservation` 的本地累计、active/seal 与冻结副本，
  - 单次协议发送、实际 stream 前的调用方可选资格检查、期限有界等待、结果事件校验、usage/result 事件即时折叠(累计快照与确认并集)、失败观测随异常传递(`_carry`/`_observation`),
  - 以及 pending/成功/失败/stop-unknown attempt 记录构造(成功与失败记录均携带 `usage` 与非空 `finalFields`;失败记录另经 `public_diagnostics` 带上有界的 `error.details`(仅 `upstream.type` 一个受控 token,或固定的缺传输 `{capability, install}`);另含真实预览侧的 `observe_delta`(缺 blockIndex 只合并连续同 kind 块、切换 kind 开新块、attempt 内从 1 起的 sequence、非法已知字段 invalid-stream)、`bind_preview` 唤醒绑定与 `retained`/
  - `discard` 保留资格标记(seal 或丢弃后的迟到 chunk 被忽略)。

## 共同合同:

- [根 openspec](../../../../../openspec/) ·
  - [usage-statistics](../../../../../openspec/specs/usage-statistics/spec.md) ·
  - [generation-channel](../../../../../openspec/specs/generation-channel/spec.md)(最小预算校验已实现;估算校正与可配置余量未实现,会话阻塞压缩由 execution 编排)
