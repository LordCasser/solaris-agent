# ori5 R10 transport 失败：SDK 诊断与轮内重试裁决（sol，2026-11-16）

取证范围：用户转交的 ori5 现场只读事实；本报告独立核对仓库代码、现有测试的断言和共同合同，**未读取现场原始 Journal 或 provider 日志，也未运行测试**。部署对应 `6ec62d6`（当前 HEAD）；诊断分析先以该提交为基线，核稿时另看到共享工作区新增的**未提交** TypeScript 诊断实现，单独评估，不把它算作已部署能力。R10 在 02:15:13.843Z 开始最后初稿调用，02:22:37.990Z 以 `transport` 收尾（7 分 24 秒）；11 轮仅此一次失败，R6 同位置 8 分 42 秒成功，R11 下一固定时间点自愈。这些事实支持诊断缺口的现实价值，不能确定该次失败属于哪条协议分支，也不能推定重试必然成功。按转交的现场证据，收尾后 CPU 归零、Journal 一致且无数据损坏，此次不是 11-15 的 transport 空转重演；**失败收尾本身正确**。

## 结论表

| 议题 | 裁决与路径 | 合同影响 | 优先级 |
| --- | --- | --- | --- |
| `transport` 来源无法判别 | **立项，审完在途 TS 有界诊断再上线**；需覆盖全部实际 `transport` 分支并守住秘密边界；进程日志由宿主采集 | 私有模块日志可为语言内；当前未提交实现导出宿主 sink，已是公开 TS API，须先裁定合同范围 | P1，短切片，与 T6 并行 |
| 小时轮失败后的处置 | **立项宿主侧告警与显式补偿**；保留 R10 failed，R11 仍按原节拍 | 应用流程，不改 SDK 合同 | P1，与日志一起验收 |
| 主回答 `retryable=true` 即轮内重发 | **现在不立项**；先量化故障来源、截止时间和业务缺口，再决定是否设计同请求有限 attempt 重试 | 若立项，改根执行合同并验收三语言；评估受影响 schema | P2，证据门后再议 |
| 公开失败回调、持久化 transport 来源或 provider 错误体 | **现在不做**；回调和新持久字段另评估，原始错误体不进入持久事实 | 回调属公开接口；attempt 形状属共同数据/可观察语义，不能作为 TS 私有补丁 | 延后／错误体不采纳 |

## 问题 1：`transport` 的归因缺口

[部署基线的协议实现](../../typescript/src/llm/protocol.ts) 中，题述四条同码路径确实存在：`fetch` 抛错；HTTP ≥500 的 `responseError`（先检查特定上下文溢出码）；SSE `error` 帧命中 `TOKEN_CLASSES` 的服务器错误词表；读 SSE 时抛出非 `ModelError` 且未取消的异常。最后一条也会把未预料的解析器/运行时异常归入 `transport`，不能据此断言都是网络断开。**四点并未穷尽源码的 `transport` 归并**：HTTP 200 的非 SSE 结构化 `{"error":{"type":"server_error"}}` 也经 `nonSseError→fromErrorObject→tokenClass` 得到 `transport`；HTTP 200 的 SSE `error.code=503` 与非 SSE `error.code=503` 均通过 `embeddedStatus→responseError` 得到 `transport`，与真实 HTTP 503 的入口不同。`runAttempt` 每次只消费一次协议流，[dispatch](../../typescript/src/core/execution/dispatch.ts) 把稳定 code 交给失败策略；`transport` 本身没有来源维度。

需修正交接中的一个绝对表述：[attempt.ts](../../typescript/src/core/model/attempt.ts) 的 `failedAttempt` **并非一律只落 `{code}`**：它可以把严格校验的 `details:{upstream:{type}}` 随失败 attempt 和终态保存；[根 session-service 合同](../../openspec/specs/session-service/spec.md#requirement-结构化服务错误) 也只允许这一种上游持久摘录。[测试](../../typescript/test/failure-diagnostics.test.ts) 已验证其保存、冷恢复重放和散文拒绝。`api_error` 这类流内帧即使归为 `model-error`，仍可能保存合规 `type`；**上述 `transport` 分类分支均没有这种来源字段**。因此 [errors/README](../../typescript/src/errors/README.md) 与 [llm/README](../../typescript/src/llm/README.md) 的“attempt 只有 `{code}`”已落后于源码；本分析不把旧描述当作新增持久字段的授权。已有异常对象内部最多保留有界 `message`，持久门会整块拒绝含散文的 `upstream`；不能把 512 字节截断当成秘密脱敏。现有 `type` 的字符正则也只按共同合同约束形式，不能单凭它证明任意上游 token 绝无秘密。

**第一切片：来源诊断，先收敛载体。** 对所有实际 `transport` 出口统一产生一条有界事件：`source` 取封闭集合 `send-exception`、`http-response-5xx`、`sse-error-token`、`sse-embedded-status`、`non-sse-error-token`、`non-sse-embedded-status`、`stream-read-exception`，实际 HTTP 状态与错误对象里嵌入的数值状态分开命名，只有前者表示传输层的真实 HTTP 5xx；可选保留有界 `elapsedMs`、`bytes`，状态只记 500–599 的整数。`TOKEN_CLASSES` 命中时只记已归类的 `transport`，原 token 或错误对象不流出。读流异常只记固定阶段或已审核的**常量白名单**类别：`Error.name` 即使符合字母数字正则，仍可由第三方构造为密钥片段，语法/长度限制不是脱敏。不输出响应体、帧、`error.message`、异常栈、URL/查询串、header、凭证或请求材料；不把日志变为恢复或计费事实。对 HTTP 先分类后记：若 5xx 响应因安全抽样的 `error.code` 被归为 `context-overflow`，不伪记一次 `transport`。日志写入失败只丢诊断，不修改 attempt、usage、终态或重发决定，符合[运行日志合同](../../openspec/specs/session-service/spec.md#requirement-可追溯执行与用量)。

载体取舍：首选私有模块 seam 只向进程日志输出安全枚举，由部署方采集；日志写入没有恢复语义。核稿时共享工作区的**在途、未提交** [transportDiagnostics.ts](../../typescript/src/llm/transportDiagnostics.ts) 和 [index.ts](../../typescript/src/index.ts) 已实现进程级全局 sink，导出包根 `installTransportDiagnostics` 与 `TransportDiagnostic`，不是“只在进程内打印日志”或纯私有 seam；宿主未安装并转发 sink 时没有任何日志。这一 TS 公开入口已有 [语言 spec 的在途改动](../../typescript/openspec/specs/native-runtime/spec.md)，但尚不能称为根合同一致的三语言能力；建议在交付前收回包根导出，将日志适配留在内部。若产品确实需要公开宿主回调，应明确全局并发/多租户归属、同步与异步回调故障、安装时机和三语言入口，再先更新共同功能合同与三语验收。协议接口 [ProviderProtocol.stream](../../typescript/src/llm/types.ts) 只有 provider、payload、secret、signal，没有 `requestRef`/attempt 身份；单凭当前进程级事件，在并发请求下无法无歧义归属 R10。若现场需要精确关联，可另设计只传安全 opaque 身份的内部 dispatch→协议诊断上下文；在已提交 attempt 增添 `source/status` 则是新持久合同，需在根 spec 先评估 schema 与三语验收，不能塞进现有唯一例外 `details.upstream`。在首次正式发布前依[版本规则](../../openspec/specs/multilanguage-sdk/spec.md#requirement-共同数据契约显式版本化)保持初始 `0.1.0`，正式发布后才按受影响 schema 的变更规则升级。

验收：用受控注入覆盖发送拒绝、真实 HTTP 503、SSE token、读流异常、**HTTP 200 + 非 SSE `server_error`**、**HTTP 200 + SSE/非 SSE `error.code=503`**，各只产一个与真实来源一致的有界事件。当前在途 [transport-diagnostics 测试](../../typescript/test/transport-diagnostics.test.ts) 反而断言 HTTP 200 非 SSE `server_error` **不产事件**，并断言 SSE 内嵌 `503` 记为 `http-status:503`；这是审查时须改的两例，不应以“四点测试通过”宣称归因闭环。注入 `Error.name="SecretTokenABC123"`（符合当前正则）及长异常消息、凭证、prompt、路径，检查**新增事件**不含这些值、Journal 与既有失败路径同形且不新增原始内容；非 `transport`、主动取消与 deadline 不冒报，诊断回调异常不改变失败终态；原请求仅一条发送、attempt 数/usage/`retryable` 与基线一致。并发两请求测试须明确标注“仅阶段可见，身份关联未保证”的限制；日志上线后再用实际现场日志与原 attempt 时间窗口关联，不能倒推 R10 的真实网络根因。

## 问题 2：`retryable` 没有主回答轮内消费方

[ModelError](../../typescript/src/errors/modelError.ts) 有内存态 `retryable`，但 [runAttempt](../../typescript/src/core/model/attempt.ts) 单次发送；[dispatchAttempt](../../typescript/src/core/execution/dispatch.ts) 对普通 `transport` 保存失败 attempt 并交失败策略，循环只在 `context-overflow` 后采纳**另一个压缩替代请求**。直接 workflow 的 [sampleDirect/replayedFailure](../../typescript/src/core/execution/workflow/request.ts)、调查的 [runFrozenRound](../../typescript/src/core/execution/workflow/round.ts) 和委派 child 的 `childVerdict` 都把已判失败用于恢复**重放判决**，不重新发送；`stop-unknown`/pending 属未判结果的中断重发。例外要限定作用域：[compaction.ts](../../typescript/src/core/execution/compaction.ts) 的摘要请求允许最多两次发送，且对任意 `ModelError` 继续，不是主回答依据 `retryable` 决策。`modelRetryable(code)` 仅在 [surface/views.ts](../../typescript/src/core/surface/views.ts) 读失败终态时派生；[surface README](../../typescript/src/core/surface/README.md)、[根公开重试分类合同](../../openspec/specs/session-service/spec.md#requirement-模型失败的公开重试分类) 和 [failure-diagnostics 测试](../../typescript/test/failure-diagnostics.test.ts) 明说它不承诺 SDK 已自动重试。设计章 [07-models §7.6](../design/runtime/07-models.md#76-模型请求重试超时和并发) 的更细 retry/退避是目标措辞，不足以覆盖实际调用链。

当前小时级 loop 的取舍是**可预期但有可用性代价**：已判失败令本轮 failed，调度与终态同批推进；[loop-channel 合同](../../openspec/specs/loop-channel/spec.md#requirement-单轮失败和持续调度) 明定普通失败不立即重做整个 workflow。[session/loop.ts](../../typescript/src/session/loop.ts) 与 [records/loop.ts](../../typescript/src/records/loop.ts) 清空 `active`，`nextAt` 取严格晚于**收尾时刻**的固定点；[loop.test.ts](../../typescript/test/loop.test.ts) 覆盖失败后只等下轮。R11 自愈是这种隔离的证据，并不能补交 R10 的业务结果。宿主应订阅或查询每轮失败并告警；若业务必须补齐 R10，可由应用在具备入口时**显式另起受控 workflow/generation 任务**，用原 `scheduledAt` 作为业务去重键、核对外部副作用，不向已启动 loop 再 POST 新 ID，也不对 R10 使用 `resume`/相同 requestId 企图复活已提交终态。

若以后确立 SDK 同请求重试，应在**该轮提交终态以前**将每次实际重发记为相同 `requestRef` 的新 attempt 序号；不能改写失败 attempt，也不能把下一个定时 submission 或恢复入口冒充 retry。必须修改已判失败的恢复矩阵：当输入未终态、原失败 attempt 已提交且仍满足冻结的次数/退避/原期限/当前授权/停止优先级时，重启继续登记下一 attempt；配额耗尽或输入已终态则重放原失败，不重做整个 workflow；`replayedFailure`、`continuationState`、child 判决及 generation 等路径要逐一验收。额外 attempt 单独计 usage、可能重复计费；原逻辑调用额度不因同一 requestRef 增加，已有按 **attempt** 计的 conversation 上限不能绕开。重发前重查当前权限与来源，沿原冻结 payload/model，取消、期限和本轮已保存停止先于退避；新 attempt 不执行此前已提交工具。重试期间 `loop.active` 仍指本轮，`nextBirth` 只由真实下一轮输入出生决定，不因新 attempt 变化；重试跨过时间点则跳过该点，终态后 `nextAt` 仍严格晚于实际收尾，不重叠、不补跑、不延长轮期限。如此改的是可观察执行语义：至少先更新 session-service/loop-channel，按影响审查 model-catalog、usage-statistics、workflow/generation 等合同及 schema，三语言实施与崩溃恢复验收后才能宣称共同交付。[执行身份设计](../design/runtime/11-execution-boundaries.md#111-输入对话与执行) 已区分网络重发的新 attempt 与下一轮的新 submission。

目前仅有一个 7 分多钟失败样本；同位置 8 分多钟成功说明长耗时正常存在，却**不说明本轮还留有足够时间再跑一次**。没有当次剩余 deadline、上游收费/副作用、失败来源及多次样本，直接启用自动重试可能只增加费用、延迟终态并跳过下一固定点，甚至把已判失败恢复成二次采样。新的“失败回调”即使只通知宿主，也不能安全地使旧终态重开；现有 `wait`/输入查询足以供终态告警，不为这一例增加公开回调。

## 排期建议

1. **维持 T6 Python/Rust 镜像的既定关键路径**；T6 针对已量化的 Journal/投影成本，不与这次干净收场的 `transport` 偶发失败合并立项。2026-11-13 起量化的三层读路径乘性成本与 23.1MB 真实样本实测，以及 [11-16 T6 测量](t6-cold-open-probe-results-2026-11-16.md)（合并 E1 p95=272.3ms > 250ms 触发并列绝对门，2B 95.4% 位于 dense 重放）给出了单独触发依据，冷开形状测试属于受控性能验证，不是 R10 故障归因。
2. **并行收敛 TS 在途诊断短切片**：先修上文两个覆盖反例及 `Error.name` 泄漏，再定封闭字段和注入测试，接进程内输出及实际运行采集；如保留在途的包根 sink 导出，先评估公开接口与三语言合同成本，不能标成纯内部日志；不接触 T6 的 storage/session 改动、不引入持久字段。宿主同时接入失败轮告警和可选的显式业务补偿，把告警到发现与补偿到完成时间列为业务验收。部署后采集所有轮次的 `scheduledAt`、终态码、attempt 时间/usage、可用的安全来源枚举及失败是否超过业务时限，保留成功轮作分母。
3. **观察后决策执行语义**：先连续记录一个完整的业务周期（建议至少 7 天），明确业务允许的失败/补齐时限。若又出现**至少两轮彼此独立、由 `transport` 导致业务时限未达成**且宿主显式补偿不足，或单次失败已明确违反硬性业务承诺，再开根 change 的设计/受控实验；这是启动评估的操作门，不把两次样本当统计证明。实验须比较同负载下“现状/一次同请求重发”的完成率、超时/跳点率、attempt 数和成本，并覆盖“失败 attempt 已提交后崩溃、重发已提交后崩溃、终态提交后重启”、撤权、取消、deadline、用量与 `nextAt`。只有确认收益和业务预算后排三语实施。若日志无法在并发场景关联真实失败或安全字段仍无法解释来源，先评估内部身份关联，再看是否值得公共回调/受控持久 schema。

## 证据边界与反例自查

- 11 轮中 1 失不能估计长期失败率、重试成功率或 SLA 净收益；R6 成功不能证明 R10 的根因是瞬断，R11 成功也不证明立即重发会成功。`transport` 可能来自 fetch、真实 HTTP 5xx、SSE/非 SSE 已分类错误、HTTP 200 正文内嵌的 5xx，也可能来自读流时未知异常。当前没有现场原始错误、请求并发关系或剩余期限，不能把概率或原因写成事实。
- 本方案最可能失效的是**可观测性只到来源层**：安全进程日志仍区分不了 fetch/读流内部异常的具体网络原因；多请求并发且无 requestRef 时无法准确对号，进程退出或采集丢失亦会遗漏。不能因有日志就承诺 R10 可追溯。若以后为了补足来源而复制异常散文/状态到公开 `details`，会穿透现有秘密边界。
- 宿主显式补偿须有应用层业务键和外部动作去重；独立新任务可能重复发送模型或再次写归档，必须保留 R10 failed 及可能的未知外部结果。未来 SDK 轮内重试最脆弱的边界是“失败 attempt 已持久、输入尚未终态”的崩溃窗口与长度未知的退避：若仍照旧 `judgedFailure` 回放，会丢掉承诺的重试；若绕开它又不守原截止/停止/额度，则会重复派发或越过固定节拍。
