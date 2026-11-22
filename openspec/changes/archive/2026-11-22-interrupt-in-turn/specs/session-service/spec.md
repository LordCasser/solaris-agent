## ADDED Requirements

### Requirement: 同轮打断投递与公开说明

对 `mode=interrupt`，`InputView.delivery` SHALL 从 `pending` 直接迁移到 `included` 或 `discarded`；`pending` 既不代表已写用户消息，也不代表 turn 已停止。`find`、输入列表及输入观察保留原 `requestId/branchId/turnId/historyHead` 的固定范围。pending 时公开目标 `turnId`、`status=accepted`、`progress.phase=pending`，没有 `output`、`cancelRequested=false`；认领后采用原 included 的进度与共享终态。`pending` 计入未结工作，不占 queued 容量（`maxQueuedInputs`），整轮停止的 `queue=preserve` 也不将其晋升。认领前丢弃仍带原 `turnId`、`delivery/status=discarded` 及原原因，无回答。读与交付沿用现有授权，原输入的 `cancelRequested` 不因局部抢占而变为 true。冷开不得将 pending 显示为本地采样中。

生效批 SHALL 在全卷连续的物理消息序列写入下一 `message:<index>` 控制槽，并与失效决定双向校验。公开 `messages` 页和 watch 均从该槽投影 `{index,role:"system",kind:"interrupt",content:"本轮回答采样已被打断。",turnId,requestId}`，其中 requestId 为新输入。后续物理消息占下一序号，分页、重连和观察共用原 index；认领、结算及重试均不再追加。模型历史入口须先统一滤除控制槽，再建立 `sourceMessages` 原消息与 wire 消息的对应；请求构建、摘要、召回及压缩的来源与内容均排除说明。说明先于认领产生的用户消息，丢弃亦保留说明。其正文仅描述控制事实；续采可见的外部新指令只来自 included 用户消息。说明不计业务 step，不作为模型指令或单独的 assistant、工具回执、模型完成事件。被打断 attempt 的 `responseRef` 不作为可读的已接受响应公开。

输入 watch 的模型 delta 除已有授权与 request/attempt 身份门外，SHALL 仅向投递 `status === 'included'` 的输入发布；pending 和 discarded 可观察其投递变化，不接收原轮模型 delta。活动与输入观察沿已有 `commitSeq` 与 request/attempt 身份清除旧预览；续采仍关联同一个活 turn 与原子树。终止本地采样后旧 attempt 不再计入在途活动。`activity.modelCalls` 与用量按真实登记计数，认领和说明均不计采样。已向客户端交付的临时 delta 通过原 partial 清除语义撤下。断线读固定消息页与当前活动快照可重建公开状态，无需重放失效的临时流。

#### Scenario: 客户端在失效与认领之间重连

- **WHEN** 已预览旧 reasoning 的客户端重连，先读固定快照、再读晚于认领的快照与消息页
- **THEN** 首份快照可见 pending、目标轮及单条说明，旧 partial 已清除；后份可见 included 用户消息，说明的 index 恒定。业务正文没有旧 reasoning，原轮仍为唯一主轮

#### Scenario: 局部取消后主轮失败

- **WHEN** 打断已生效，随后主轮在认领前被整轮停止
- **THEN** 可读输入为 discarded，messages 保留一次控制说明，不含该输入的用户消息、失效采样的助手正文或任何伪工具回执

### Requirement: 打断后显式恢复与未知结果

服务 SHALL 只从完整持久事实恢复。冷 `open`、查询、观察、同 ID 重投均不写业务事实、不认领、不发信号、不派发。`recover` 先处理整轮终态、原停止与到期，通用收尾不依赖可运行的旧模型或 `execute` 许可。其余续行动作要求原实现/选择可用，当前主体获准 `execute`，发送或采用前通过原材料当前 `read` 与执行资格复核；授权未知或缺恢复依赖保持 blocked、零出站，恢复入口自身的 `execute` 被拒时不得启动驱动或写 `result-unknown`，仍可在授权恢复后按原检查点裁决；执行中确认撤权按原授权失败收尾。认领与派发通过同一原轮的持久位置串行取得一次资格；并发/重复 recover 与存活驱动不能产生两份认领、消息或新请求。

| 最后完整提交 | 显式 recover 的唯一处置（此前冷开均为零派发） |
|---|---|
| 接纳未生效，只有内存 pending 意图或半条尾批 | 按原日志处理旧轮，零打断认领。若原普通 answer 已可能发出而无可采信结果，依原合同 `result-unknown`。完整记录只含 pending 却缺同批失效决定，或其 turn、branch、attempt 对不上，为 503 `corrupt-session`，不得猜补或派发。 |
| 已生效但未认领，含信号尚未发出、旧驱动未结算 | 从决定补齐旧 attempt 的 `cancelled` 结算、保留计量；同轮唯一认领并继续。冷进程没有旧本地流可等。不得重发旧采样。 |
| 认领批半写／认领已提交但新请求尚未冻结 | 前者回到未认领；后者沿持久的同轮续采位置冻结一次，只读已纳入消息。不得重复纳入或重新选择归属。 |
| 新请求已冻结，零已登记 attempt（可证未发） | 复核原绑定、材料 `read`、`execute` 与期限后，以原 `requestRef` 和冻结 payload 登记首个 attempt 并首次派发。该逻辑名额在冻结时已扣，不重冻、不重复扣额。W-05 若需摘要，沿其既有检查点与额度续作。 |
| 续采 attempt 已登记，无权威结果且无新的失效决定 | 获准 `recover` 后按 `result-unknown` 有限收尾、零重发，不能猜测工具调用。入口 `execute` 被拒时保留该检查点，不写 `result-unknown`。若有新的完整失效批，按已生效未认领或其后的认领检查点继续。 |
| 新响应已存、工具声明未写，或声明／终态已存 | 响应成功批须私存工具候选的原顺序及每项的 provider 调用 ID、名称与参数。声明未写时从已存候选经正常资格校验按原序声明一次，零重采样。已有声明按原调用身份配对，不能重做可能已有外部副作用的调用；已存终态直接返回。 |

原驱动在线时可自行完成合法认领与派发；冷开后的显式恢复只续有检查点可证的工作。已有终态只读，已停止优先于到期，同次尚无决定而到期按 deadline。未认领者随整轮终态 discarded，已认领者随原轮收尾；零重复投递。无主轮在途的旧工作仍受各自既有恢复规则约束。

#### Scenario: 失效已落盘、回执和取消信号均未发出

- **WHEN** 写入打断批后进程退出；重开、读取并同 ID 重投，随后两个调用方同时 recover
- **THEN** 前三次操作均零采样；recover 只结算一个旧 attempt、提交一次认领和一个新冻结请求。已经到期则直接按原期限收尾，两个 recover 均不得发送

#### Scenario: 新请求已冻结、首次派发尚未登记

- **WHEN** 续采冻结已花掉树的最后一个模型名额，零 attempt 时退出，再以有效绑定、当前读权和 execute 恢复
- **THEN** 以原 requestRef 和 payload 首次发送一次，新增冻结数与重复扣额数均为零

#### Scenario: 发送不确定时恢复入口被拒

- **WHEN** 新 attempt 已登记，无权威结果或新失效决定，首次 recover 被拒 execute，随后获准 recover
- **THEN** 首次保留未决检查点且不写 `result-unknown`，获准后才按 `result-unknown` 收尾，两次均零重发

#### Scenario: 新响应已存但工具声明未写

- **WHEN** 成功批已保存两个有序工具候选，尚未写声明时冷开并获准恢复；另一断点中声明与可能的外部派发已存在
- **THEN** 前者零重采样，按原序、原 provider 调用 ID、名称与参数各声明一次，再按原资格配对。后者沿既有调用恢复，可能有副作用且结果未知的调用按原合同配对 `result-unknown`，不重新执行外部写入
