## MODIFIED Requirements

### Requirement: 实际能力声明

服务 SHALL 明确声明已启用的排队、正文流、分支重选、手动压缩与同轮原位打断能力。`SessionView.capabilities` 对所有通道公开布尔 `manualCompact` 和 `interruptInTurn`，两者在 `interactive` 为 `true`，在 `generation`、`workflow`、`loop` 为 `false`。能力表示通道支持该操作，当前采样资格在接纳时裁决。未启用的控制模式 SHALL 按能力错误拒绝。普通输入文本只作为内容。

#### Scenario: 调用未启用的插入模式

- **WHEN** 调用方以未启用的插入模式提交输入
- **THEN** 服务按能力错误拒绝，不静默退化为 followUp

#### Scenario: 非 interactive 通道调用手动压缩

- **WHEN** 调用方在 `generation`、`workflow` 或 `loop` 会话上调用手动压缩
- **THEN** 服务按能力错误 `unsupported-capability`（400）拒绝，不修改会话状态

#### Scenario: 空闲与忙时读取能力

- **WHEN** 一个 interactive 会话从空闲进入主轮工具批，另一个会话为 workflow
- **THEN** 前者两次读取的 `interruptInTurn` 均为 true，后者为 false；空闲或工具批仍须通过下述采样资格检查

## ADDED Requirements

### Requirement: 精确主轮的打断接纳

服务 SHALL 提供 `submit(requestId, content, {mode:'interrupt', turnId, branchId?})` 的三语言同义入口与 `POST /channels/{channel}/sessions/{sessionId}/inputs`。HTTP 新请求为 `{requestId,content,branchId,mode:"interrupt",turnId}`。服务在首个宿主回调前捕获目标分支（SDK 省略时为当时的 current）、turn 和当时的候选 requestRef/attempt，或固定无候选。`turnId` 是原样回传的非空不透明字符串。新 ID 的 `interrupt` 缺少它、值类型错误或为空，或其他普通 submit 模式夹带 `turnId`，均返回 400 `invalid-input`。非交互通道对合法形状的该模式返回 400 `unsupported-capability`。HTTP 禁止正文注入 `submitter`；原生新 interrupt 携带合法 `submitter` 返回 400 `unsupported-capability`。不接受 `scope`、`queue` 或默认目标。

HTTP 新请求的 `branchId` 缺失、为空或类型错误返回 400 `invalid-branch-id`。对可识别的既有 `requestId` SHALL 先按原重读与可信提交者冲突合同处理。经当前 `read` 返原句柄／HTTP 200，即使正文、分支或目标轮已变；零新增写入、信号、执行或恢复。新 ID 的格式校验后 SHALL 先检查 `submit`，拒绝为 403 `forbidden`、不可确认为 503 `authorization-unavailable`。失效一个 attempt 是此项输入接纳的效力，不要求整轮 `cancel` 授权。宿主回调重入后及最终提交前 SHALL 复核同 ID、分支、全轮停止/期限及目标 attempt 身份；不能从原检查的采样改指随后启动的另一采样。首次成功持久接纳返回原式 Submission／HTTP 202，不等待新答案。

对新 ID，服务 SHALL 在当前授权后按下列顺序裁决业务冲突。拒绝的请求一律零输入、零局部停止、零排队；全轮已有的停止或已到的期限按原合同收尾。

| 最终提交边界所见 | 结果 |
|---|---|
| F 波手动压缩未终结（含 blocked） | 409 `compaction-busy` |
| 提交的或入口捕获的 branchId 与 current 不同 | 409 `stale-branch` |
| `turnId` 未标识本 session 的主轮（含另一 session、child） | 404 `turn-not-found` |
| 指定主轮不属目标分支，或另一个主轮已活动而其 ID 与指定的不同 | 409 `turn-mismatch`，即使所指旧轮已结束 |
| 目标已终结且无其他活动主轮，或其整轮停止决定已生效／已到期 | 409 `turn-finished` |
| 活动目标在下述窗口之外，或候选 attempt 在回调期间已换、已被抢占 | 409 `no-interruptible-answer` |

可打断窗口 SHALL 从主 conversation 最新 `origin=interactive-turn,purpose=answer` 请求的最新已登记 attempt 在本进程实际开始采样（`started === true`）起，保持到其完整响应（含工具候选）被持久接受、失败结算或资格被撤销的首次提交裁决。目标主轮须 running、无整轮停止且未到期，请求无 `request.result`，attempt 为 `pending` 且无失效决定。传输已经返回、`isActive` 已清除但结果尚未提交时仍可打断。已冻结但尚未开始采样、只在冷卷上找到未决登记、等待并发许可、W-05 摘要、`ask`、`recall` 合成、父级 `observe(wait=true)`、已接受响应等待资格/工具执行/配对时均无资格。流过 text、reasoning 或片段工具参数不关闭窗口。采样结果提交与局部失效在同一串行边界二选一；最终助手消息和 turn 终态已提交时走上表终态或失配行。所有拒绝均不改作 `steer`、`followUp` 或 `interruptAndSend`。

#### Scenario: 终态重试、失配与未知目标

- **WHEN** T1 已结束，新 ID 指定 T1，分别在该分支空闲及 T2 采样时提交；另两次分别传子轮 ID、缺少 turnId
- **THEN** 依次为 `turn-finished`、`turn-mismatch`、`turn-not-found`、`invalid-input`；T2 的 attempt 不受影响。一次已接纳请求的同 ID 重投经 read 仍返回 200

#### Scenario: 不在主轮采样窗口

- **WHEN** 主轮已接受工具声明，模型回调迟至此时才尝试打断，或父轮正等待 `observe` 而子轮正在采样
- **THEN** 新 ID 返回 `no-interruptible-answer`；先前已声明的调用依原序配对，等待与子采样继续；目标选择不向后等待下一次 answer

### Requirement: 失效决定与有限排空

服务 SHALL 在同一原子提交内保存输入的 `pending` 投递、当前 branch/主 turn、原 `requestRef` 与 attempt 身份、独立于 attempt 终态的失效决定、与其双向关联的稠密物理控制消息以及已观测计量。这是生效的唯一线性化点。仅在提交成功后向该 attempt 发本地停止信号；完整提交丢回执按已生效处理，未完整提交不发信号、不发布说明。一个 attempt 最多接受一条打断。不同 ID 争用时仅首个提交成功；后续新 attempt 自身进入窗口后可以再次被显式打断。

生效后 SHALL 清空该 attempt 的可见 partial 并以其身份封住在途和缓冲中的 delta、reasoning、完整响应、错误和工具回调。每次采样派生独立子取消控制器，局部取消只 abort 该控制器，禁止调用共享 `Submission.abort()` 或按根输入扫描的 stop-unknown。旧成功/失败提交被拒，驱动对失效采样返回 `null`。在既有有限本地收尾时限内排空或隔离旧流并释放一次许可后，主驱动继续同轮主循环。超时隔离后旧回调再也不能发布业务事件或影响新 attempt；无需等待远端确认。以原身份将旧 attempt 结算为 `cancelled` 一次，按计量合同保留已观测值。旧响应零采纳，零新增助手回复、step、工具声明、派发和回执。更早已提交的工具事实和子调查继续归原轮。

#### Scenario: 流尾与工具调用迟到

- **WHEN** 旧 attempt 已发出预览，打断提交后 provider 无视取消，先返回完整工具调用、再返回正文或错误
- **THEN** 旧预览清空，持久结果中该 attempt 为 cancelled；所有迟到业务输出均被隔离，工具执行数和 step 数增量均为零；新 attempt 的第一条预览只含新内容

#### Scenario: 同批写入失败或竞争

- **WHEN** 两个新 ID 竞争同一 attempt，或第一次追加只写半行
- **THEN** 一个完整获胜批次最多产生一次失效与一次接纳；失败半批无公开输入且不触发取消。若旧响应的接受先提交则两个请求均无权撤销该响应

### Requirement: 同轮认领与下一请求冻结

`pending` SHALL 专属于接受时的目标 turn；每轮同时至多一条未认领 interrupt。它不占只统计 `queued` 的 `maxQueuedInputs`、不进入两个排队目标，也不在 `queue=preserve` 时晋升。在新的主 answer 实际开始采样前，另一个新 ID 对同一仍活动且可续的目标返回 `no-interruptible-answer`，不能合并或替换 pending。排空后原驱动或显式恢复在主步先消费合法子来信，再于冻结前复核整轮停止、原期限及共享模型余额。余额已尽则同批按 `model-call-limit` 结束原轮，未认领的打断输入保留 `turnId` 并记为 `discarded/model-call-limit`。条件满足时按全卷物理接纳序合并 pending 与截点前所有 `next-step` steer，在单批中将有效者标为 `included`、各追加唯一用户消息，记录唯一的同轮续采位置。认领中的过期输入同批 `discarded/deadline`，零用户消息；若仅打断输入自身过期而原轮有效，旧采样仍失效，按原轮有效历史与剩余额度继续。截点后到达的 steer 留待其下一合法主步，`next-turn` followUp 仍按 FIFO 等待。

续采 SHALL 使用新的冻结 `requestRef`、原主 `turnId`、conversation、分支、执行归属、已锁定选择、历史及输入树预算，纳入刚认领的消息与合法可消费来信。原冻结请求与此前闭合步骤保持可复核。冻结和发送遵循完整窗口验算、W-05 以及当前材料（含 `sources` 与原具体 `prepared`）的 `read`、模型 `execute`，不按打断输入换模或重置工具/模型次数。期限取原 turn 与已纳入各输入绝对期限的最早值，未设期限视为无上界。三语言公开 interactive 宿主声明 SHALL 接受可选 `limits.maxModelCalls`，为 `configuration.limits.maxModelCalls` 提供宿主上限；开放配置时，原根输入接纳时固定的选择（缺省取宿主值）约束整棵输入树。认领不预留名额。续采属于新的逻辑 answer，首次冻结与同树并发工作原子争用一个共享名额；输入树额度已满则不冻结、不派发，按 `model-call-limit` 收尾。仅已有独立 conversation attempt 上限的路径使用 `model-limit`。原轮累计至少两条外部输入 `included` 时，续采请求的 submitter 置空，身份保护工具按 `submitter-required` 拒绝。W-05 的替换请求与传输重试仍沿各自原计数规则。所有 `included` 输入共享该轮唯一结果。已存停止决定优先，同次发现期限到达先按 `deadline`。认领前整轮停止、失败或到期时同批令 pending `discarded`、原因随原轮；已认领的输入保持 included、随原轮终态。未认领 steer 仍按既有终态回退合同，followUp 沿既有队列策略。

局部打断 SHALL 保留存活子调查、未消费来信、原输入树额度与有效父期限。认领提交后，父轮须将收紧的期限立即传播至已运行的子采样与等待，按父子最早有效期限继续原 create/observe/send；父轮最终完成仍须等全部受监督后代收尾。整轮停止或失败时按原监督合同级联。失效响应中提议创建的 child 从未受理。

#### Scenario: 满队列、子调查和插入次序

- **WHEN** T 的主 answer 与 child 正在采样，收件箱有子 `send`；物理接纳序为 steer S1、打断 I、steer S2，另有排队的 followUp
- **THEN** 主轮先消费子来信，再依 S1、I、S2 各写一条用户消息，续采 submitter 置空；followUp 等下一轮。child 和在途等待接收收紧期限，父轮最终收尾等待后代。若队列在 I 到达时已满，I 仍可接纳且不占队列容量

#### Scenario: 从宿主声明进入共享树额度

- **WHEN** 三语言宿主分别用公开 interactive 声明设置 `limits.maxModelCalls=2`，在 `configuration.limits` 开放此字段，根输入选择 1 次或沿用宿主的 2 次；首个 answer 消耗一次后被打断
- **THEN** 选择 1 次时，认领前余额为零，pending 与原轮同批按 `model-call-limit` 收尾且没有续采请求。沿用 2 次时，认领保留 included，续采与 child 在冻结时争最后一个名额，至多一个新逻辑请求冻结；另一方触发 `model-call-limit`，已认领输入共享原轮限额结果

#### Scenario: 只有打断输入到期

- **WHEN** I 在认领前到期，T 仍有时间和额度且没有待纳入的 steer
- **THEN** I 带目标 `turnId` 记为 `discarded/deadline`，不写 I 的用户消息。T 使用原有效历史和期限冻结新的 answer，旧采样仍为 `cancelled`

#### Scenario: 全轮取消跨过认领边界

- **WHEN** `queue=preserve` 的整轮取消分别在打断生效后认领前、认领提交后胜出
- **THEN** 前者把 pending 记为 discarded/cancelled，后者保留 included 并共享取消结果；两者均按整轮合同处理后代。没有新的主轮承接该打断输入
