# ori5 transport 两处 SDK 结构问题：独立研判（grok）

日期：2026-11-16。范围：只读源码与合同，对照现场转述做可证伪裁决。本工作区 `typescript/src/llm/protocol.ts` 仍是四路直接抛 `ModelError('transport', true)`，没有诊断日志。父任务称「进程内四点有界日志」已在另一实现会话开工；下文不把未入库的实现当成已交付。未读取、未引用 sol 路产出。

现场只当作待解释的一次观察，不当作原因已经定位：hourly session `13aabb31-4659-4162-ad02-3642a69cb512` 的 R10（调度 `2026-11-16T02:14:13.707Z`）在长生成上于 `02:15:13.843Z`–`02:22:37.990Z`（7m24s）以 `{code:"transport"}` 失败，整轮 failed，R11（03:14Z）自愈；同位置 R6 曾 8m42s 成功。部署包来自工作区 `6ec62d6`。本研判没有重放该 journal。

## 结论表

| 项 | 裁决 | 路径 | 合同影响 | 优先级 |
| --- | --- | --- | --- | --- |
| 问题 1：四路 `transport` 零归因 | **立项，只做进程内有界日志** | TypeScript 语言内切片；Python/Rust 不在本切片 | **不改** `session-service@0.1.0`。日志不是恢复或计费事实 | 现在收口。不插到 T6 Python/Rust 镜像前面，也不互相阻塞 |
| 问题 1：把 phase/status/token 写入 attempt 或公开 `details`；新增宿主失败回调 | **不立项** | 若重开：先改根 `session-service`，再三语言验收 | 放宽「`upstream.type` 是唯一上游字段」即共同语义变化。首次正式发布前版本号仍写 `0.1.0`，不能借此当成语言内修复 | 触发条件见问题 1 末 |
| 问题 2：loop / 主回答路径轮内自动重试 | **不立项** | 若重开：根 `loop-channel` + `session-service`，三语言 | 改变「模型错误即本轮失败、不立即重试」和「`retryable` 不表示 SDK 已自动重试」 | 低于问题 1，也低于在途 T6 镜像。一次 11 轮 1 失不够开门 |
| 问题 2：宿主复活该轮或把重试做成新的 loop 输入 | **不做，也没有这个公开 API** | 宿主最多轮外另开非 loop 提交做补偿 | 复活失败轮、重接纳同一时点已经被合同禁止 | 不排进 SDK |

## 问题 1：transport 失败零归因

### 核实

TypeScript `chatCompletions` 把下列入口收成同一个 `ModelError('transport', true)`，且都不带 `details`：

| 入口 | 位置 | 扔掉的、本来安全的区分信息 |
| --- | --- | --- |
| 发送期 `fetch` 抛错 | `typescript/src/llm/protocol.ts:358` | 运行时错误的 `name` / 系统 `code`（如 `ECONNRESET`）。`catch` 为空，信号未中止才改抛 |
| HTTP ≥500 | `:40` `responseError`，由 `:369` 调用 | 已经在手的状态码。非 2xx 只抽样 ≤8192 字节的 `error.code`，正文不留 |
| 词表命中 transport 行 | `:57` `TOKEN_CLASSES`，经 `:78`–`:83`，由 `fromErrorObject`（`:99`）和 `streamError`（`:159`）使用 | 命中的封闭 token（`server_error`、`bad_gateway`、`overloaded` 等）。命中帧明确不写 `details` |
| 读流中的非 `ModelError` | `:474` | 与发送期相同：底层异常被换成无字段的 `transport` |

取消和期限不是这四路。`:358` 与 `:474` 都先 `signal.throwIfAborted()`，中止仍是 `AttemptAborted`，不是 `transport`。

转述里的两句需要收紧，否则方案会建在错误的写入点上：

1. `details.upstream` 不是「词表未命中」这一种。`streamError`（`:150`–`:160`）在两类对象帧上构造它：词表未命中，以及命中 `api_error` 因而落 `model-error`。命中 `transport` 的帧不加 `details`。2xx 非 SSE 的 `fromErrorObject` 只改 code/retryable，不写 `details`。`typescript/src/errors/README.md` 写「attempt 记录照旧只有 `{code}`」指的是这后一条，不是所有模型失败。
2. 即便内存里的 `ModelError.details` 带了 `upstream`，journal 也多半留不住。`publicDiagnostics`（`typescript/src/core/model/attempt.ts:281`–`:292`）只接受恰好 `{upstream:{type}}`；多一个 `message` 或 `truncated` 就整份拒绝。`upstreamDiagnostic`（`protocol.ts:128`–`:136`）在有 message 时会同时写入 type 与 message。因此带说明的 `api_error` 帧在 attempt 上仍是 `{code}`。`failure-diagnostics.test.ts` 把 `{upstream:{type,message:'secret'}}` 列为拒绝样本，这是当前闸门，不是疏忽。根合同 `session-service`「上游错误类型是有界的唯一例外」要求保留受控 `type`、不保留 `message`；实现选择的是「多一个字段就整份丢掉」，而不是「投影到 type」。本报告不把这个闸门差异单独立项：它不解释本次 `transport`，改它会碰到同一条持久化合同。

失败记录的形状由 `failedAttempt`（`attempt.ts:330`–`:336`）决定：`error` 只有 `code`，外加闸门放过的 `details`。workflow 调查的 `FailurePolicy.keepsCause` 为真（`workflow/round.ts:110`），所以缺的是协议根本没放上诊断，不是执行层丢了 cause。公开面再按 code 派生 `retryable`（`views.ts:61`–`:64`），不回读协议现场。

Python（`chat_completions.py` 的 `_response_error`、`_TOKEN_CLASSES`、`:514`/`:609` 的解码错误、`:637` 的总 `except`）和 Rust（`chat_completions.rs` 的 `response_error`、`TOKEN_CLASSES`、`:1016` 发送失败、`:1066` 读块失败、`:1156` 尾字节失败）是同一个码，不是同一组 catch。不能把 TS 的四段 phase 写成三语言已经共享的合同。

7m24s 的墙钟不能选出是哪一路。TS `fetch` 与 Python `ClientTimeout(total=None)` 都没有短的连接超时；输入期限显然晚于这次失败，否则终态会是 `deadline` 而不是 `transport`（`dispatch.ts:147`–`:154` 期限压过 provider code）。所以「发送期挂住 7 分钟」和「流已经开始、读到第 7 分钟断开」都成立。R6 的 8m42s 成功只证明同位置可以跑完，不证明 R10 与 R6 同路。

### 方案

**字段（全部可选，缺则省略该键）：**

| 键 | 允许值 | 禁止 |
| --- | --- | --- |
| `phase` | `send`、`status`、`frame`、`read` 四选一，对应上表四路 | 自由文本 |
| `status` | 仅 `status` 路已经拿到的整数 100–599 | 从正文猜 |
| `token` | 已命中的词表 token，或运行时 `error.code` 且匹配既有 `^[A-Za-z0-9_.:-]{1,64}$` | `error.message`、URL、header、正文、截断后的 512 字节说明 |
| `elapsedMs` | 非负整数，本次协议发送的本地耗时 | 用量、正文长度、prompt 摘要 |

不把这些字段挂到 `ModelError.details`。`failedAttempt` 会读 `details`；挂上去要么被闸门丢掉，要么一旦有人放宽闸门就进 journal。日志在四条 `throw` 之前写，写失败不得改变即将抛出的错误。

**载体：进程日志，不是模块公开缝，也不是宿主回调。**

- 根 `session-service` 已写明：运行日志只记必要的脱敏故障，不作为恢复或计费事实（规格「保存解释接纳、模型调用、结果和终止原因所需记录」一节）。这是现成载体。
- 宿主回调是新的公开行为，要改同一份规格才能三语言一致。ori5 就算收到回调也不能复活这一轮（见问题 2），所以回调不解决现场。
- 协议层看不见 `requestRef`。关联用时间与码即可。不要为了打上 requestRef 把 payload 或 secret 传进日志函数；`ModelRequest` 里两者都在。

**语言内，不升合同。** 不改公开 HTTP 字段、attempt 形状、`retryable` 含义或恢复裁决。按 `AGENTS.md`，这是语言内部可观察性，不是共同语义。首次发布前本来也不递增 schema 版本。跨语言完成要等 Python/Rust 用各自的 catch 边界对齐同一组 phase 词，在此之前不宣称三语言都有这份诊断。

**验收（TS 切片，缺一条即未完成）：**

1. 四条夹具分别打出 `send` / `status` / `frame` / `read`，公开投影仍是 `{code:'transport', retryable:true}`，journal 的 `error` 仍只有 `{code:'transport'}`，无 `details`。
2. 帧 message 或 HTTP 正文里放入固定哨兵（形如密钥、整段 prompt）。日志行、attempt、公开 `details` 都不得含该哨兵。
3. 调用方 abort 与输入期限仍是 `AttemptAborted`，不打成 `transport` 日志。
4. 词表命中 `transport` 的流帧仍不写 `details.upstream`；未知 token / `api_error` 的内存诊断与 `publicDiagnostics` 拒收带 message 的形状保持不变。
5. 日志函数抛错时，向外仍是原来的 `ModelError`，attempt 仍提交。
6. 根 spec、根 README 的 schema 表、`modelRetryable` 词表无差异。

### 现在不做，以及重开条件

不把 phase、status、token 写入 attempt 或公开错误。重开条件要同时满足：问题 1 的日志已经在一次真实长调用上分出 phase；宿主有公开 API 层面的分支需求，而且该分支只依赖上述封闭词，不依赖 message；再改根 `session-service` 的「唯一上游字段」句子，三语言一起验收。在那之前，放宽 `publicDiagnostics` 让它「丢掉 message、留下 type」也单独不算本问题的修复——它不覆盖本次四路。

## 问题 2：retryable 没有轮内消费方

### 核实

`retryable=true` 没有主回答 / loop 轮内的消费方。

- `runAttempt`（`attempt.ts:202`）对冻结请求发送一次。`protocol.ts:341` 写明一次 HTTP，重试记账归 core。
- `dispatchAttempt` 的循环只为 `context-overflow` 换一条已采用的 replacement（`dispatch.ts:259`–`:288`）。同 payload 不重发。`transport` 走 `failed()`，记一次 failed attempt，再 `policy.fail(code)`。
- 公开 `modelRetryable` 的合同文本和 `session-service`「模型失败的公开重试分类」都写明：它只回答「同一请求再发一次是否可能不同」，不表示终态可原地恢复、远端副作用可重做，或 SDK 已经重试。`failure-diagnostics.test.ts` 守的是这张派生表，不是自动重试。
- `docs/design/runtime/07-models.md` §7.6 把指数退避、`retryAfterMs` 和按类重试标为目标设计，不是已交付 API。同章验收要求 429/5xx 的次数有界，且 SDK、协议、宿主三层不得相乘。源码里没有 `maxAttempts` 字段；设计文档那句「当前类型提供有限 maxAttempts」与当前 `typescript/src` 不符，不能当成已经有轮内预算。

唯一的有限重发在压缩摘要：`SUMMARY_ATTEMPTS = 2`（`compaction.ts:88`、`:197`）。它对该请求的**任何** `ModelError` 再试一次，不看 `retryable`，也不覆盖调查的主回答。不能把这段抄到 loop 上。

`judgedFailure`（`attempt.ts:307`）和调查的 `continuationState`（`compaction.ts:460`–`:469`）把已提交的 failed attempt 当成终判：`stop-unknown` 才可以沿同一 `requestRef` 的下一序号重发；其他 code 恢复时 `port.fail` 并不再派发（`workflow/round.ts:214`–`:219`）。直接采样的 `replayedFailure`（`workflow/request.ts:144`–`:153`）同样用最后一次判定挡住第二次发送，注释写明重试是宿主的新输入。因此「轮内重试」若发生在失败记录已经提交之后，恢复路径会把它当成已裁决，不会补发。

loop 的合同比这个更硬。`openspec/specs/loop-channel/spec.md`「单轮失败和持续调度」：普通模型错误有限收尾后等下一个固定时点，不立即重试整个流程；不覆盖失败结果，不重置该轮预算。失败轮不复活。`execution/loop/run.ts` 只调用 `runWorkflow`；`loop/README.md` 写明本轮失败不就地重试。`nextAt` 在终态批次里推进到严格晚于收尾瞬时的下一个格点，越过的格点不补跑。`requestId` 为 `loop-` 加时点毫秒，同一时点只接纳一次。

`nextBirth` 不是调度。它是 `session/inputs.ts` 里下一 sibling input 的出生 commit seq，用来切 `listInputs` 投影。轮内多一次 attempt 不产生新 input，不移动 `nextBirth`。把重试实现成新的 loop 提交会同时撞上 requestId 唯一和 `nextAt` 只前进。

额度是两套，重试必须分开算：

- `takeModelCall`（`treeQuota.ts:124`–`:148`）按本对话已提交的 answer/summary/ask **attempt** 计数，pending 与 `stop-unknown` 也算。第二次发送可能把本轮打成 `model-limit`。
- `logicalModelCalls`（同文件 `:62`–`:65`）按冻结请求计，注释写明 attempt 不是 request，传输重试不加逻辑调用。选择器上的树额度不会因第二 attempt 加一。

期限从本轮接纳起算，派发前复查。R10 的 7m24s 没有触达期限，只说明剩余时间当时大于 0；不说明够再跑一轮同长度生成。远端在断连后是否继续计费，本地无法知道（`07-models.md` §7.4、§7.6）。对已经流了数分钟的调用自动再发，可能是第二次完整生成。

### 裁决

**不改 SDK 的 loop 执行语义。** 小时级 loop 丢掉一轮、下一格点自愈，是当前合同的行为，不是实现漏接了 `retryable`。一次瞬断没有给出「SDK 应该在轮内吃掉它」的证据。宿主侧能做的是看见公开的 `retryable: true` 后告警，或另开一个非 loop 提交做业务补偿。宿主不能通过 submit、resume 或同一 requestId 重跑 R10。

若以后仍要做 SDK 重试，必须先写成根合同场景，而不是在 `runLoop` 里加循环。最低约束：

1. 重试是同一冻结 `requestRef` 的新 attempt 序号，发生在该输入终态批次之前。不是 `judgedFailure` / `continuationState` 的恢复重放。进程若死在失败 attempt 已提交、下一次尚未发出的窗口，今天的恢复会保持失败；要补发就必须改这个窗口的定义，并写明崩溃两侧。
2. 不新建 input，不改 `nextBirth`，不重接纳 `loop-<ms>`。终态批次仍是现在的 `settled`：重试把收尾推过下一格点时，该格点按现合同被跳过。小时间隔上，7 分钟量级的一次重发通常还落在同一小时内；间隔更短或本轮起步已晚时，重试会删掉下一轮而不是推迟它。合同要明确接受这个代价。
3. 只对协议层 `retryable===true` 且尚未产生工具副作用的发送重试，次数有界（建议与摘要一样最多一次额外发送，而不是抄摘要的「任何 ModelError」）。`takeModelCall` 与原 `deadlineAt` 继续有效；期限胜出时终态是 `deadline`，不盖回 `transport`。
4. 成功则本轮可以 completed，失败 attempt 保留为花费事实。这已经改变「一轮模型错误 ⇒ 该输入 failed」的可观察结果，所以 `loop-channel` 与 `session-service` 的两句都要改，三语言验收。`retryable` 仍不得改成「SDK 已经重试过」。
5. 设计 §7.7 的三层相乘禁令保持：宿主不得再包一层同样的自动重试。

这些句子没写进根 spec 之前，不开始实现。

## 排期

在途事实以 2026-11-16 当时 T6 进展为准：TypeScript 侧片 0（冷开探针触发并列绝对门 E1 p95=272.3ms>250ms）、片 3（不可变生成索引文件 + manifest 发布）、片 4（loop/generation hydrate + 尾部等价，真实样本冷开 E1 中位 B 140.7→12.4ms、2B 270.2→16.6ms）与片 5（rewind 同代强制发布，B 136.8→12.8ms、2B 265.1→15.9ms）已验收，Python/Rust 镜像按语言内 change 另排且禁止打成一个大包（后于同日完成三语言收口）。本工作区看不到那份未入库的 transport 日志。

建议顺序：

1. **继续 T6 的 Python/Rust 镜像。** 它有已经触发的测量门和 TS 验收，和这次 transport 无共享写面（journal 索引 vs `llm/protocol`）。不要为了一次自愈的小时失败暂停它。
2. **并行收口 TS 四点日志**，仅限问题 1 的字段、载体和六条验收。它是下一次同类事件的仪器，不修复 R10，也不改变 loop。与 T6 镜像并行的前提是写面不重叠；若同一实现者只能做一件，先做完手头的 T6 语言切片再做日志，因为日志不解除已触发的冷开工作。
3. **日志进入 ori5 之后只观察。** 不据此加轮内重试，不把日志词表提前镜像到 Python/Rust。镜像的触发是：TS 切片按上面六条验收通过，且至少又有一次生产长调用被打出 phase。镜像仍是语言内 change，用各语言自己的 catch 对齐 phase 词，不改根 spec。
4. **明确不做：** 持久诊断字段、宿主失败回调、主回答/loop 自动重试、放宽 `publicDiagnostics` 来「修好」`api_error`、把 `SUMMARY_ATTEMPTS` 套到调查轮、为等待重试而新建 loop 输入或移动 `nextBirth`。

问题 2 的重开门：问题 1 的日志已分出 phase，并且不少于三次互不隶属的长调用 `transport`（不同轮、不是同一次重放）都落在 `send`、`status` 或 `read`，当时没有工具副作用；每次的剩余期限都盖得住一次同长度重发，`maxModelCalls` 至少还能记一次 attempt；产品方书面接受「重试跨格点则跳过下一轮」。三次是为了排除这一次 1/11 的单点。缺日志分类、缺期限余量或已经产生过工具调用，都不开门。

## 证据边界与反例

这一次不能证明：

- 失败率。11 轮里 1 次，且 runtime 是 11-16 凌晨清理后重建的，没有长窗口基线。
- 四路里的哪一路，以及是网关 5xx、流内 `server_error`，还是读流套接字错误。归因在抛出前被丢掉了。
- 再发一次会成功。R6 是另一小时的另一份冻结请求，不是 R10 的重放。
- 收场干净是通例。转述只覆盖这一轮：CPU 归零、journal 一致、失败处理走了现有终态。没有第二份崩溃窗口。
- 下一小时自愈对业务足够。合同就是下一格点新输入；缺的那一小时没有补跑样本。
- 与 11-15 的 transport 空转是同一缺陷。本报告只确认这次终态路径会提交 failed attempt 并推进 `nextAt`，没有对照 11-15 的代码差异。

本方案最可能失效的地方：

1. **日志到不了排障的人。** 进程日志若没进现有采集，下一次仍是零归因。验收第 1 条必须在测试里捕获该行；只改 `protocol.ts` 而不接到部署进程实际保留的输出，等于没做。这是本方案比持久字段弱的地方，也是故意不碰 secrets 边界的代价。
2. **实现时把 `error.message` 放进日志或 `details`。** 512 字节上限不是脱敏。上游 message 可以回显 prompt。哨兵测试是用来杀死这个扩展的。
3. **用 TS 四段 phase 描述 Python/Rust。** 两边还有解码失败、尾字节失败和总 catch，墙钟相同的事件会落在不同 phase。在镜像切片按各自 catch 重画之前，不能拿 TS 日志给另外两种语言定性。
4. **有人用这份日志证明该自动重试。** `read` 或迟到的 `status` 发生在流已经跑了数分钟之后时，远端可能已经完成并计费。自动重试的失效面是双倍生成，不是「再试必定成功」。摘要路径的两次尝试不能当作反例已经做完：它不看 `retryable`，也不处在会跳过下一 loop 格点的终态批次里。
5. **把 `nextBirth` 当成调度旋钮。** 改投影出生序不会重发 R10，也不会让失败轮复活；弄错的话会破坏 `listInputs` 的固定页，而那正是 T6 已经分开的读路径。
