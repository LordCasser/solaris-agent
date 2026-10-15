# DeepSeek Harness：权限边界、子智能体与协作生命周期

## 阅读范围与证据标准

- 固定版本：[571902028a75c64c1d767f4ae5fd099485f0ddf0](https://github.com/deepseek-ai/deepseek-harness/tree/571902028a75c64c1d767f4ae5fd099485f0ddf0)。本文所有“当前”都只指此版本。
- 方法：只读完整本地历史，对选中提交读取相对第一父提交的 diff，再核对固定版本实现与回归测试。文中提交均已用 `git merge-base --is-ancestor <sha> 571902…` 确认可达。没有安装依赖、运行仓库代码或执行测试；“测试覆盖”指已阅读测试断言，不声称本次运行通过。
- 区分三种证据：历史 diff 证明当时改变了什么；当前实现证明现在的执行路径；测试构造证明作者覆盖了哪种反例。注释、提示词、SAFETY 文档和提交说明只能说明意图，不能单独证明隔离。
- 下文把“权限/审批”“模型选择授权”“消息发送者身份”“活动实例所有权”“OS 沙箱”分开。它们不是同一层，也不能互相替代。

## 先读结论

1. **`approval='never'` 的含义是所有进入审批服务的请求自动拒绝，不是所有工具自动放行。** 不需要审批且被工具策略、沙箱允许的普通操作仍能执行。把它与 `danger-full-access` 组合，才会形成“不受沙箱约束且不再弹审批”的另一种部署状态。
2. **本地子智能体是一份独立会话和一个可恢复的活动实例，不是独立安全域。** 它与父体共享进程和可信插件环境。独立消息历史、scope、工具表、工作目录都不等价于 OS 隔离。
3. **持久身份与运行实例身份必须双重核验。** Session ID 用于血缘与恢复；确切的 live Agent 对象用于授权当前操作。只检查 ID 会把旧对象、同 ID 重建和异步恢复竞态混为一谈。
4. **发送成功、日志持久化、模型已消费、最终结果、资源已释放是五件不同的事。** 项目有意把它们拆开；不应向产品用户笼统呈现成“已完成”。
5. **子任务结果不是唯一生命周期信号。** 有效答案和清理失败可以同时存在；中断也不等于销毁整个子树。
6. **模型 allowlist 只约束模型显式选择的路由。** 配置默认值和纯继承不在这一授权名单的同一语义内；它不是所有模型流量的全局防火墙。
7. **协作层后来主动放弃了第二套持久邮箱。** 收敛到 Agent inbox 减少双重队列/确认状态的复杂度，代价是接受回执不再承诺独立的 durable delivery/retry，旧 pending mail 也不再自动投递。

## 当前控制关系速查

| 操作/对象 | 实际凭据或约束 | 它没有保证什么 |
| --- | --- | --- |
| 创建本地/外部 activation | 注册表中的确切 live parent；provider capability 检查；可选深度限制 | 任意同进程插件都被当作不可信代码隔离 |
| 普通子智能体 send | 确切 live sender；直接父子关系；冷恢复再核验持久 parentSession | 同级任意互发；得到 messageId 就已持久化/消费 |
| ancestor interrupt | 确切 live ancestor + activation 保存的 ancestry；禁止 self/sibling/stale | 中断整个子树；同步等到目标终止 |
| human interruptByParent | Remote 层调用权限 + live activation 的 direct-parent 地址匹配 | 单凭 parent ID 就构成整个网络入口的认证 |
| activation.dispose | 绑定到这一次 residency 的闭包；child-first release | 影响未来同 ID 冷恢复；保证第三方 provider 按时响应 |
| Team peer send | Team roster 精确身份；Lead 的对子代理路由权限；保留真实 sender 归因 | 将 teammate 变成 Lead，或授予它 Lead 的 spawn/interrupt 权限 |
| Team task write scopes | task CAS、owner/Lead 变更规则、冲突警告 | 文件锁、文件系统写隔离、自动合并 |
| 子模型选择 | Session 记录的显式 provider/model allowlist + adapter preflight | 默认继承路由也必须在名单；全局费用限额 |

来源：[SubagentRuntime.startActivation / sendMessage / interrupt][src-subagent-service]、[manager 的发送与血缘核验][src-manager-message]、[TeamRoster.tryMembership][src-team-roster]、[TeamRoster.interrupt][src-team-interrupt]、[TeamTaskBoard.update][src-team-task]。

## S1. 继承审批改为拒绝升级：避免子任务自己扩大可执行范围

**历史改变。** [501c3a8ab68f44628551eeac16332a53e41c94a7](https://github.com/deepseek-ai/deepseek-harness/commit/501c3a8ab68f44628551eeac16332a53e41c94a7)（2026-08-10）将 `captureDelegatedPolicyOverrides` 从读取父 `approval.overrideOf` 改为：只要 approval service 已组合，子会话就写入 `never`；同时加入 delegation runtime-context 提示。早期“父 sandbox/approval 都复制”的设计因此被明确修改。

**失败反例。** 父会话是 read-only，但其 answerer 会同意升级。子智能体执行 write 并请求 `sandbox_permissions='workspace-write'`。如果直接继承父的 ask，子任务会发起可扩权审批，也可能挂在无人关注的交互上。当前测试故意注册一个总是返回 `allowed-once` 的 answerer，断言它完全没被调用、文件不存在、子日志仍记录 asked/decided，并返回升级拒绝。[回归测试][test-child-approval]

**修复机制。** 创建开始第一次 await 之前，快照父的显式 sandbox override；approval 固定为 never；fork 时在继承前缀之后追加 delegation 事件，避免旧历史中的宽策略盖过当前快照。冷恢复读子自己的日志，不再次捕获当前父权限。[capture / append][src-child-policy]、[startLocal][src-manager-start]。

**代价和边界。**

- 子任务需要更高权限时只能把限制交给上层处理。提示词建议“不重复重试”只是模型指导；实际拒绝由 approval/tool/sandbox 路径完成。
- 只复制**显式 override**，没有把所有部署默认值冻结成完整安全快照；未切换的 sandbox 仍依赖组合默认值。测试明确保留这种行为。
- 这不是不可改的 capability ceiling。可信 host 仍可通过 setter 追加新的 child sandbox 事件；测试明确验证后写事件优先。它证明“模型所用入口默认不能自行审批”，不证明“任何同进程代码都无法改权限”。
- 这里适用于本地 DSH 子会话；外部 Codex/Claude/ACP/SDK provider 有各自能力和权限配置，不能直接套用。

证据：[默认值、创建期间父切换、子后续切换、冷恢复测试][test-policy-inheritance]。

**可复用点与适用条件。** 继承策略应记录来源、捕获时间和实际默认值版本；明确哪些字段是不可增加上限、哪些可由可信 host 撤销/修改。不要把一句“scope fixed”当成实现。

## S2. 模型路由不能只靠隐藏参数；显式 allowlist 与继承策略必须分别定义

**历史改变。** [7c626fb5d2a5ff32542c3bee5b64642d21856b90](https://github.com/deepseek-ai/deepseek-harness/commit/7c626fb5d2a5ff32542c3bee5b64642d21856b90)（2026-08-25）删除 `enableModelSelection` 的 unrestricted 路径，改为设置中的 `enabled + allowedModels`；启用但空名单在加载边界报错。发现接口也只列授权 provider/model，而不是把整个 adapter catalog 当成权限名单。

**失败反例。** 工具 schema 不展示 provider/model，不代表客户端或模型 JSON 无法强行传入。当前实现不仅隐藏字段，还在 `requestedAgentOptions` 再拒绝；开启时 `assertAllowedModelSelection` 校验最终有效 provider/model，连“只传 reasoning_effort”也会对所作用的有效路由执行 allowlist 检查。测试覆盖禁用状态强传字段、越名单路由、effort-only 绕过尝试。[实现][src-model-selection]、[测试][test-model-selection]

**修复机制。** tool 层按顺序完成：读取父最近一次已记录 request config → 合并部署默认/显式字段 → 校验 allowlist → adapter resolveCallConfig 预检 → 重新检查 subagent provider 注册对象没有在 await 期间被 HMR 替换（不是对 LLM adapter 对象作相同身份保证） → 检查 abort → 开始 activation。[调用顺序][src-model-call]

**另外一个容易忽略的继承问题。** provider/model/effort 取父最近的 request header，而不是一成不变的创建参数；换路由且未显式提供 effort 时删除旧路由的 effort，避免把 A 模型的推理档位硬套到 B 模型。maxTokens 仍来自创建选项。[父参数与兼容合并][src-child-model]

**代价和剩余约束。**

- 纯继承、不带选择字段的调用允许使用名单之外的部署/父默认模型，测试专门固定了这一点。这是“授权模型自主选择”的名单，不是“所有数据只能发给这些模型”的数据治理名单。
- 设置按新根 Session 采样并记录；已有会话工具定义不热更新，子会话继承既有决定。这样有可复现性，但禁用某路由不会自动撤销所有旧会话的能力。
- provider 的“展示 catalog”与“允许精确 model ID”不同：允许的精确路由可以不在 advertised list 中，由 adapter resolve 验证，不能误报“未展示就非法”。
- 这些检查在 model-facing tool 入口；可信 host 直接调用 runtime 的 AgentOptions 路径是另一层 API，不能宣称这是全进程费用/供应商准入墙。

证据：[Session 采样/继承][src-model-policy]、[设置冻结与越权测试][test-model-settings]。

## S3. 删除不用的“用户权威”支路，比维护可伪造标记更可靠

**历史改变。** [853f4d5cfbd7dd2cb54626556f8f6c80fae37e18](https://github.com/deepseek-ai/deepseek-harness/commit/853f4d5cfbd7dd2cb54626556f8f6c80fae37e18)（作者日期 2026-07-30）移除了 followup 的 `SubagentAuthority` union、`UserAuthorityGrant` mint 方法和未用的公开 residency query。diff 中旧设计本来依赖 service-minted token 防止 `{kind:'user'}` 伪造绕过 direct-parent 检查；生产 adapter 没有使用这一分支，于是直接删去。

**当前机制。** 普通 send 要求 exact live sender；发给父需自己仍是对应 resident activation；发给子需 direct-parent lineage。冷恢复异步读取 Session 后检查 parentSession，最终同步 inbox admission 前再次核验注册表对象身份。`MessageSource` 只用于归因，不能代替授权。[manager sendMessage / authorizeLineage / submitAdmitted][src-manager-message]

**失败反例。** 老父对象 A 启动 cold resume；中途 A dispose，同一 Session ID 恢复出新对象 B。仅比较字符串 ID 会让 A 的悬挂操作跨到新实例。当前测试在 resume 内放 barrier，替换父实例，要求旧调用失败；另有 shallow copy 同 ID 的 stale Agent 拒绝用例。[同 ID 替换测试][test-stale-parent]

**不要过度解读。** 当前仍有专用 host/Remote `interruptByParent`，它为了父离线时仍可停止子任务，按 durable parent 地址匹配 live activation。它不是原 followup 的通用 user grant。网络认证/Remote access 必须在入口完成，manager 的 parentSessionId 只验证关系；它本身不是用户认证凭证。[Remote 控制实现][src-remote-control]

**可复用点与适用条件。** 把“用户/host adapter 可做的操作”与“agent 可做的操作”分成窄入口，不接受模型提供的 `role:'user'`、sender ID 或 source 字段作为权威。每次跨 await 后都要检查授权对象是否仍是当前实例。

## S4. 中断一个 turn、销毁 activation、关闭子树，是三个不同操作

**历史改变。** [d769d3cbb7c32cc4f1a4ff32cf5b30af96ea9f34](https://github.com/deepseek-ai/deepseek-harness/commit/d769d3cbb7c32cc4f1a4ff32cf5b30af96ea9f34)（2026-08-06）让祖先可以中断更深后代。固定版本的 manager 保存 materialization 时的 exact live ancestry，验证 caller 对象仍在 registry，禁止 self、sibling、stale、unrelated caller；不是凭 root ID 允许所有控制。[interrupt 实现][src-interrupt]

**具体行为。**

- 本地 interrupt 调 `cancel({kind}, {keepInbox:true})`，只停目标当前 activity，保留未领取 inbox 和已发布后代。返回只说明信号已发出，不说明目标已经 idle。
- 外部单次执行无法保留本地 inbox；abort 后进入该 activation 的 dispose。
- `dispose()` receipt 捕获准确 activation 对象，不能“按 ID”误杀后来同 ID 的新 residency。
- root/manager drain 先关闭 admission，再处理已接纳的 materialization，最后 child-first 回收；与普通 interrupt 不同。

**测试反例。** 中断 child 时 grandchild 继续跑；深层祖先允许；self/sibling/stale 拒绝；已经完成/不存在的目标允许 no-op；与 dispose 抢跑时不重复发取消。[回归测试][test-interrupt]。旧 receipt 不影响新实例的机制见 [receipt][src-receipt]。

**代价。** 用户说“停止这个任务”若 UI 只调用 interrupt，可能还有后代继续工作和排队消息等后续唤醒。产品必须提供精确文案与单任务/子树选项，不能让“Cancel”一词同时代表这三种效果。

## S5. 创建中的后代也属于资源图：只遍历 published children 会过早释放祖先

**历史修复。** [4767528ed8eba96abddf43401e7c134917bbac73](https://github.com/deepseek-ai/deepseek-harness/commit/4767528ed8eba96abddf43401e7c134917bbac73)（2026-09-21）。原 `finishDisposal` 只取 `ownedChildren` 中已经进入 resident map 的 activation。一个更深外部 provider 还在异步 start，尚未 published，这条分支会被遗漏。

**失败反例。** child → grandchild 正在 start；祖先 dispose；provider start 在取消后才返回 handle，且 handle cleanup 还在等待。旧逻辑可能先释放 child/祖先，再由迟到启动路径处理资源。当前回归用深度 1 和 2、startup barrier 与 cleanup barrier 分别控制时间，断言 cleanup 未结束前 ancestor 仍在 registry。[回归测试][test-pending-descendant]

**修复。** materialization 在启动时就保存 live lineage 和 settled promise；dispose 把 `lineage.includes(childAgent)` 的 pending materializations 一起 abort，并等其 publication/rollback 全部结束。只失败的分支不会阻止其他分支清理，最后聚合错误。[materialize][src-materialize]、[finishDisposal][src-finish]

**代价/边界。** 安全回收需要等待真实清理结束，因此 provider 不响应取消会拖住销毁；这不是靠 Map 能消除的问题，需要外部进程 owner、终止升级和等待上限配合。Team 自己另有 disposal timeout，不能把“超时返回”说成资源已确认释放。

**可复用点与适用条件。** 资源所有权从“admitted but unpublished”开始，不能从“已显示子任务卡片”开始。关闭入口、取消、回滚、发布、通知与 release 要有明确顺序。

## S6. 答案成功与清理成功必须拆开，否则清理错误会吞掉有用结果

**历史修复。** [6e38051503e35b56cb384edc0eb7dec4108d7fa2](https://github.com/deepseek-ai/deepseek-harness/commit/6e38051503e35b56cb384edc0eb7dec4108d7fa2)（2026-09-21）把 `notifySettlement(activation, terminal)` 改为传真实 captured `result`。旧 terminal 在任意 cleanup 失败时被改成 `{output:[],stopReason:'error'}`，导致已经计算出的答案不再交给父模型。

**当前双通道。** `finishDisposal` 等 teardown 完成后：给父通知真实 execution result；release ownership；生命周期 observer 仍收到 cleanup-aware terminal；`activation.result` 交付 execution result；`dispose()` 对 cleanup 错误 reject。result capture 本身失败才使 result reject。[实现][src-finish]

**反例与测试。** 本地 child 已完成答案但 AgentHandle.dispose 抛错；外部 run 已有答案但 run.dispose 抛错。父仍能得到答案，同时清理错误不被掩盖。当前测试在 [continuation.spec.ts:L3119 起][test-cleanup-result]，历史提交同时修改 external-activation 回归。

**代价。** 单一 success 布尔值无法表达这个状态；调用方必须读取结果与 cleanup failure 两条信息。反过来，仅看到结果 resolved 不代表没发生资源泄漏。固定版本还把 final flush 作为 best effort，失败记录 warn，恢复可能看到旧状态；不是 crash-proof 的 result delivery。[flushFinalState][src-receipt]

## S7. “日志里没有失败”不等于成功：首次 turn append 失败会产生假完成或永久等待

**历史修复。** [1dbbc59d3eb6ccdf2d01896b311c24208e0ab0c6](https://github.com/deepseek-ai/deepseek-harness/commit/1dbbc59d3eb6ccdf2d01896b311c24208e0ab0c6)（2026-10-06）。原本仅从已提交 Session events 派生 local result。首次 `turn/end` append 失败时找不到 ending，可能默认 completed；首次 `turn/start` append 失败时初始输入一直未领取，idle activation 因 inbox 不空永远不能结算。

**修复机制。** exact child 的 `agent/error` 记录 `failureAt=session.seq`，唤醒结算检查；只在同一 Session 有 `turn/end.seq >= failureAt` 时清除。capture 看到未被后续 durable ending 取代的 live failure 就返回 error；settlement 允许这种失败越过自身未领取 inbox，但仍等 owned descendants。[observeLocalFailure / captureLocalResult][src-local-failure]、[settlementState][src-finish]

**反例覆盖。** start/end 首次 append 失败、随后 durable turn 成功恢复、其他 Agent error 不污染子会话、旧 turn/end observer 重入发出新错误不能被旧通知清掉。[回归测试][test-local-failure]

**代价/残余。** `failureAt` 是运行期兜底事实，并非另一套完整持久日志；进程死亡后不能凭它恢复原始失败原因。该设计避免在存储本身失败时继续“相信只有 durable log 才是真的”，但不会凭空提供 durable audit。

## S8. 已接纳修正必须先处理，再提交结构化最终结果

**历史修复。** [6f0174b5a2b5a57fede82c7727ca89daaee01cfb](https://github.com/deepseek-ai/deepseek-harness/commit/6f0174b5a2b5a57fede82c7727ca89daaee01cfb)（2026-10-06）。原 `canComplete` 只看 owned children，`deliver` 只在结果已经 captured 后拒绝新输入。

**失败时序。** 模型正在生成答案 41 → 父消息“应该是 42”进入 nextStep 或 nextTurn → 较早 response 调用 structured_output 并结束本轮 → correction 随后被消费，但 terminal tool guard 已阻止修改结果。还存在 execute 已 stage、post-execute 或外层 PTC 尚未最终接受期间继续接纳输入的空隙。

**修复。** 允许 capture 的条件变成“无 owned child 且两队列为空”；从 stage 开始关闭 input，经 pending 的外层 transport 直到最终 captured；post-execute/外层 transport 失败删除 stage、重新允许输入。`tools/result` 是提交点，execute 返回成功还不是最终接受。[manager attachStructuredRuntime][src-materialize-setup]、[structured.ts][src-structured]

**测试。** 用 barrier 覆盖 steer/queue 修正、native/PTC 后处理接受与拒绝；先拒绝 41，再消费 correction，提交 42；已关闭 activation 后冷恢复不继承旧 schema。[回归测试][test-structured]

**代价。** 必须向 sender 显式返回 INPUT_CLOSED，而不能假装接收稍后再说；结构化输出变成事务终点，不能顺带保留“还能随时更改答案”的交互预期。若应用要持续修订，应采用新的 activation/版本化结果协议。

## S9. 停靠 inbox 与正在工作必须分开，否则 host 等待永不返回

**历史修复。** [b730d6c0c9a9212a2026b534b0f364725654f64e](https://github.com/deepseek-ai/deepseek-harness/commit/b730d6c0c9a9212a2026b534b0f364725654f64e)（2026-10-06）。中断可以留下未领取 steering，而 Agent 已 idle；activation 为了以后恢复仍 resident。若 host completion barrier 一律等 activation.result，就会等一个没有自动 wake 的停靠队列，直接子任务和深层叶子都能卡住。

**修复。** `waitForChildren` join progressing work、维护、external execution、closing、pending materialization 和尚未发布的 ownership hold；对 idle 且只剩待唤醒 inbox 的 local child 不再等 final result。inbox 插入/领取/丢弃和 ownership 变化 poke observer，每轮重新扫描，覆盖一个 sibling 等待期间另一个复活的情况，不靠定时轮询。[实现][src-wait-children]、[竞态测试][test-parked]

**不可抹平的语义。** 持久 SDK/ACP host 可以保留 parked child 以后唤醒；headless 关闭会丢掉未消费输入。发送回执只是 admission：当前测试明确“accepted but unlogged message 没有自动 replay”。caller signal 在接纳后 abort 也不会撤销已接纳工作。[接纳与持久化测试][test-acceptance]

**可复用点与适用条件。** 输出状态至少分 running、waiting-for-wake、settled、closing，避免用一个 idle 同时表达“可结束 host”和“全部工作可靠完成”。如果产品需要可靠消息，应另做 durable inbox/outbox、幂等 key、已消费 acknowledgment，而不是把内存 messageId 当交付承诺。

## S10. 递归深度必须持久化；容量额度要从准入到清理统一计费

**历史修复。** [0d00106fa8a25c148eb67538210104f010cec70d](https://github.com/deepseek-ai/deepseek-harness/commit/0d00106fa8a25c148eb67538210104f010cec70d)（2026-07-19）。旧 depth 只有运行时 AgentOptions，恢复后的 child 变成 depth 0，于是每次 restart 都能绕过 maxDepth。diff 把 delegationDepth 写进 header、JSONL/SQLite，并恢复到 loop。

**当前机制。** `delegationDepthOf=max(persistedHeader,runtimeOption)`，运行时只能加深不能降低；childDepth 再加一，非法整数和 overflow 拒绝。工具每次调用时读取配置 cap，provider 不支持 depthLimit 就不能偷偷声称已执行该 cap。[depth.ts][src-depth]、[childDepth][src-child-model]、[tool 调用][src-model-call]

**反例。** depth-1 child 恢复时没有 runtime depth，仍必须被 maxDepth=1 拒绝产生 depth-2 后代；header=2 而 runtime=1 仍按 2。引入提交新增了对应测试。固定版本还检查负数、-0、小数、NaN、overflow。[当前边界测试][test-child-model]

**容量与代价。** 当前默认 cap 为每个连续受管父链 8 个活跃子 activation，工具默认 maxDepth=1。slot 在 materialization 前 reserve，直到 handle disposal 后释放；caller-await 和 parent-delivery、不同 provider、后代都共享池；新冷恢复也需要 slot，向已有 resident child 发消息不再占一个。缩小容量不杀已有子任务。[ActivationPool][src-pool]、[配置][src-config]、[容量测试][test-capacity]

**边界。** 这是进程内、按 live root identity/受管链的并发限制，不是全账户总预算；`provider-managed` 明确把递归限制交给外部 runtime。可信 service caller 省略 maxDepth 也与 model-facing tool 的默认值不同。需要成本上限还须全局 token/费用/跨进程配额。

## S11. 子会话组合转向 preset 管理，但 fork 继承和显式选择不能混同

**历史链。** [a9afe7620000f3bb933266a0c34548b44678ee63](https://github.com/deepseek-ai/deepseek-harness/commit/a9afe7620000f3bb933266a0c34548b44678ee63)（2026-10-08/09）增加 spawn 的独立 preset 选择和恢复；[648ab5167e0fcf3aa9eceb417bbef48d147785fe](https://github.com/deepseek-ai/deepseek-harness/commit/648ab5167e0fcf3aa9eceb417bbef48d147785fe)（2026-10-09）去掉新请求的 persona/toolFilter，把新子会话统一交给 preset。历史 descriptor 中已有的 persona/filter 只在 cold resume 继续恢复。

**失败/设计反例。** 同样名为 coding 的 preset 已 HMR 出新 generation；父仍使用旧 generation。省略 preset 应延续父实际组合，显式选择 coding 应使用新版本，不能只比较字符串“相同”就复用。测试断言显式子看到 new_preset_only，继承子和父仍看到 preset_only。[generation 测试][test-preset-generation]

**当前机制。** spawn 可独立 mount；省略时 composeFrom(parent.ctx)。fork 不允许独立 preset，即使指定与父同 ID 也拒绝，避免“继承历史但换工具组合”的歧义。独立选择事件在 child descriptor 前记录；冷恢复只读 own suffix，区分 inherited selections，并从 projected latest selection 还原，而不是只看 creation header。[composition][src-child-composition]、[coldResume][src-cold-resume]、[恢复测试][test-preset-restore]

**代价/边界。** 更少的临时 persona/filter 自由度，换来可解释、可恢复的组合。preset 决定工具可见性，不自动变成权限 ceiling；工具入口仍须检查调用者。普通 fork 还可能带入父已有数据/指令，不能把 fresh spawn 和 fork 当同等隐私隔离。

## S12. 隐藏提醒工具不是授权：调用者限制必须放到每个执行入口

**历史修复。** [1b1b09e1fbee329aac942b4c9d26dc5c952cf107](https://github.com/deepseek-ai/deepseek-harness/commit/1b1b09e1fbee329aac942b4c9d26dc5c952cf107)（2026-09-29）补齐四个 schedule tools 的 delegated caller 拒绝。此前 preset deny 和服务的 arming 检查不足以代表“子任务不能使用提醒”：list、delete、只改内容的 update 也需要限制。

**当前机制。** 四个工具执行体都先以 `delegationDepthOf(exec.agent)>0` 返回稳定 `subagent_session`，不派发 schedule service；拒绝无 Agent 的调用。10 月 preset 重构后工具可以出现在子任务 schema 中，但运行期限制仍在。这恰好证明“能看见”与“被授权执行”应分开。[tool helper / call sites][src-schedule]、[四工具测试][test-schedule]、[真实 preset 继承后的拒绝测试][test-child-schedule]

**代价。** 不隐藏时模型可能尝试一次再收到可纠正错误；隐藏也仍应保留执行校验。拒绝值是业务错误对象（测试中 `isError=false`），消费者不能只看 transport/tool isError 就判断动作成功。

## S13. Team 采用 Lead 中介的 peer 通信，不把所有成员都升级成共同所有者

**历史取舍。** [c772c85c173d6727504195f7a3d8546a23de259f](https://github.com/deepseek-ai/deepseek-harness/commit/c772c85c173d6727504195f7a3d8546a23de259f)（2026-09-26）删除 `TeamMailbox` 的第二套排队/投递逻辑，新消息直接送进 Agent inbox。[a5098110cff77f81a700cc65918dd405e073b939](https://github.com/deepseek-ai/deepseek-harness/commit/a5098110cff77f81a700cc65918dd405e073b939)（2026-09-27）进一步删除历史 mailbox recovery dispatcher；旧 queued/delivered 记录仍可解码/投影，但旧 pending 不再自动发送。

**当前权限关系。** roster 用 exact live Agent + durable member row 决定身份；普通 subagent 没有 Team 成员资格，不能因父消失而变成新 Lead。只有 Lead 可 spawn 和 interrupt。peer send 可以互发，但服务用 Lead 的 direct-child 控制权路由，同时把真实 caller ID 放进 `agent-message {form:'relay'}`；归因与控制权不混合。[roster][src-team-roster]、[sendAdmitted][src-team-send]

**为什么值得借鉴。** 让一个队列所有者负责 wake/steer/取消，避免 Team mailbox 与 Agent inbox 各自记录成功且需要跨日志确认。固定版本没有因此取得 exactly-once 保证：messageId 表示接纳，不代表模型已读；失败不会保留可自动重试的 Team intent。[direct-send 回归][test-team-send]

**任务板边界。** task 变更有 expectedRevision CAS、owner/Lead 权限、依赖检查；write_scopes 是提示冲突，不是文件锁。多个成员仍可写同一 shared checkout，必须另有工作树、锁或合并流程。[task-board][src-team-task]、[任务授权测试][test-team-task]

**代价/残余。** 历史 pending 兼容性有明确牺牲；Lead 必须活着才能经它解析/路由的路径不能假定离线可靠。成员创建先落 provisioning，检查初始 prompt 的 durability 后标 active；失败名称仍被保留并计入成员数，便于审计但不是可无限重试的池。

## S14. 模型“我是谁”要从实际运行身份注入，不能只放在最初任务文本

**历史修复。** [219be197c9cbecc02de4250d1471d710ba9f660b](https://github.com/deepseek-ai/deepseek-harness/commit/219be197c9cbecc02de4250d1471d710ba9f660b)（2026-10-13）删除 spawn prompt 前手工拼的 teammate system-reminder，增加 `team:identity` required runtime context，由 `ctx.agentTeams.membership(agent)` 渲染当前 role/name。

**反例。** fork 带入父的身份文本、压缩删掉原始提示、冷恢复或关闭 optional runtime context，都可能让模型缺失或误认自己的 name/Lead，继而发错 target。当前测试覆盖 fresh/fork、普通 Lead fork、teammate 的 host fork、compaction、suppression 和冷恢复。[测试][test-team-identity]

**修复与边界。** 模型可见身份由运行时重建且被 session log 记录；工具执行的权限仍由 roster 精确核验，不能因为文本写了“Lead”而授予权限。它修复的是模型理解与路由质量，不是通过提示词实现安全认证。

## 外部 provider：同叫 subagent，不应声称继承了同一权限模型

- Codex、Claude Code 的 `capabilities` 不接受 DSH 任意 agentOptions/outputSchema/depthLimit，模型由 provider 实例配置；DSH SDK 只开放其明确支持的 route options。
- Codex native `permissionMode='never'` 对应 wire 的 `{approvalPolicy:'never'}`，并没有在这一路径显式写 sandbox；`dangerously-bypass-approvals-and-sandbox` 才同时写 `sandbox:'danger-full-access'`。其 native 设置不是 DSH ApprovalService 的同一个枚举/执行路径。
- Claude 默认为 `dontAsk`；显式 `bypassPermissions` 是另一个配置。无交互子任务的权限/elicitation/user dialog 会按 provider 实现拒绝或结束，不能期待父 UI 会神奇接管。
- 外部 process 的环境清洗、独立 DSH home 与 OS confinement 是不同事情。清洗 ambient credentials 不会阻止被显式传入的 env，也不是对磁盘凭据或所有任意命名 secret 的完整信息流隔离。

直接证据：[Codex 配置][src-codex-config]、[Codex wire 权限映射][src-codex-wire]、[Claude native 配置][src-claude-config]、[SDK capability / route defaults][src-sdk-config]。更多权限、临时批准、文件路径和凭据实证见配套专题 [权限、审批与沙箱边界](approval-and-sandbox.md)。

## 这些历史案例覆盖的验证维度

以下按触发条件整理已有反例与测试方法，供理解同类系统时对照；并不据此选择任何项目的组织结构或架构。

1. 同 ID 的旧 Agent/新 Agent 互换，在每个异步权限校验后重测；旧 receipt 不得影响新 activation。
2. 让 provider start、模型 route preflight、图片能力读取、persist flush、post-execute、dispose 各停在可控 barrier，再触发取消/权限变化/父替换。
3. 首次 turn/start 与 turn/end append 故障都测；不能依赖日志里总存在 ending。
4. child 在未发布、已发布未接纳、已接纳未落盘、已落盘未消费、正在清理时分别终止，核对所有权和用户可见状态。
5. 子任务 explicit override、默认值、one-shot grant、cold resume、fork stale prefix 分开测试，确保临时批准不被继承/持久化。
6. “无参数纯继承”“只改 effort”“显式换 provider/model”“adapter catalog 未展示但精确路由有效”分别定义模型选择授权。
7. structured output 在 correction 已排队、后处理待定、外层 PTC 失败时不能提交旧值。
8. 同步中断只承诺发信号；清理确认与结果状态分开显示，并明确是否停止后代。
9. 有需要才增加 durable mailbox；如果要可靠交付，明确持久化/幂等/消费确认，不用内存 admission receipt 假装 exactly-once。
10. 工具表可见性、业务权限、Remote 访问、审批、OS sandbox 分层验证；每层写出自己的可信计算基和绕过假设。

## 已核对的提交与第一父节点

以下逐条以第一父节点为 diff 基线；不把 merge message 或当前文件中的注释当成历史修复证据。

| 提交 | 第一父节点 |
| --- | --- |
| [501c3a8ab68f44628551eeac16332a53e41c94a7](https://github.com/deepseek-ai/deepseek-harness/commit/501c3a8ab68f44628551eeac16332a53e41c94a7) | `1ac58714d1efa55730b248103f1a40888749c8e7` |
| [7c626fb5d2a5ff32542c3bee5b64642d21856b90](https://github.com/deepseek-ai/deepseek-harness/commit/7c626fb5d2a5ff32542c3bee5b64642d21856b90) | `ebe8d4db1cf57c5640cd0045626e487c226d3ffe` |
| [853f4d5cfbd7dd2cb54626556f8f6c80fae37e18](https://github.com/deepseek-ai/deepseek-harness/commit/853f4d5cfbd7dd2cb54626556f8f6c80fae37e18) | `7428cdf41e8680d949ae173f3fd6f39b9107e56f` |
| [d769d3cbb7c32cc4f1a4ff32cf5b30af96ea9f34](https://github.com/deepseek-ai/deepseek-harness/commit/d769d3cbb7c32cc4f1a4ff32cf5b30af96ea9f34) | `4b29f9ca7a7a72f1f6289717d5460ffff8b690cb` |
| [4767528ed8eba96abddf43401e7c134917bbac73](https://github.com/deepseek-ai/deepseek-harness/commit/4767528ed8eba96abddf43401e7c134917bbac73) | `55cbf441d0d1823132d33ccdcfd5154c8f33e6c2` |
| [6e38051503e35b56cb384edc0eb7dec4108d7fa2](https://github.com/deepseek-ai/deepseek-harness/commit/6e38051503e35b56cb384edc0eb7dec4108d7fa2) | `1cfb187611b3af03ac285aa5ed420adc6cdc073d` |
| [1dbbc59d3eb6ccdf2d01896b311c24208e0ab0c6](https://github.com/deepseek-ai/deepseek-harness/commit/1dbbc59d3eb6ccdf2d01896b311c24208e0ab0c6) | `5b9dd9696385e2a61eac5e3b366da8a5f09a792c` |
| [6f0174b5a2b5a57fede82c7727ca89daaee01cfb](https://github.com/deepseek-ai/deepseek-harness/commit/6f0174b5a2b5a57fede82c7727ca89daaee01cfb) | `b49deaa8ee30eaf3ec06cf65de61b6baa6ba147d` |
| [b730d6c0c9a9212a2026b534b0f364725654f64e](https://github.com/deepseek-ai/deepseek-harness/commit/b730d6c0c9a9212a2026b534b0f364725654f64e) | `9b1fc3be05c8fa0dfa948f99e7dbd9d10840b20c` |
| [0d00106fa8a25c148eb67538210104f010cec70d](https://github.com/deepseek-ai/deepseek-harness/commit/0d00106fa8a25c148eb67538210104f010cec70d) | `e05e7a0870cfc96836ee877d9b58ad815850c4f9` |
| [a9afe7620000f3bb933266a0c34548b44678ee63](https://github.com/deepseek-ai/deepseek-harness/commit/a9afe7620000f3bb933266a0c34548b44678ee63) | `76a60e0f0ca35d4d9a155208a1f5cb9365b5c529` |
| [648ab5167e0fcf3aa9eceb417bbef48d147785fe](https://github.com/deepseek-ai/deepseek-harness/commit/648ab5167e0fcf3aa9eceb417bbef48d147785fe) | `a9afe7620000f3bb933266a0c34548b44678ee63` |
| [1b1b09e1fbee329aac942b4c9d26dc5c952cf107](https://github.com/deepseek-ai/deepseek-harness/commit/1b1b09e1fbee329aac942b4c9d26dc5c952cf107) | `fc395556b68fcd9f7c04c2fcbaace5cc18a6923d` |
| [c772c85c173d6727504195f7a3d8546a23de259f](https://github.com/deepseek-ai/deepseek-harness/commit/c772c85c173d6727504195f7a3d8546a23de259f) | `cf7c3d9ea5dd8ff4bc0e6c53345ecd1297a553ba` |
| [a5098110cff77f81a700cc65918dd405e073b939](https://github.com/deepseek-ai/deepseek-harness/commit/a5098110cff77f81a700cc65918dd405e073b939) | `a98efc71152089dbefe112f28d2dec3b2b31a846` |
| [219be197c9cbecc02de4250d1471d710ba9f660b](https://github.com/deepseek-ai/deepseek-harness/commit/219be197c9cbecc02de4250d1471d710ba9f660b) | `7a27ac50aa2f787a507f895b8bfd215078b8cc22` |

## 源码与测试索引（固定版本）

[src-subagent-service]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/index.ts#L250-L394
[src-manager-start]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L379-L475
[src-manager-message]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L534-L732
[src-child-policy]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/child-agent.ts#L220-L279
[src-child-model]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/child-agent.ts#L39-L119
[src-child-composition]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/child-agent.ts#L121-L218
[src-model-selection]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/tool-subagent/src/model-selection.ts#L89-L196
[src-model-call]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/tool-subagent/src/index.ts#L280-L335
[src-model-policy]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/tool-subagent/src/index.ts#L398-L445
[src-remote-control]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/index.ts#L429-L537
[src-interrupt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L178-L244
[src-receipt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L1186-L1226
[src-materialize-setup]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L877-L924
[src-materialize]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L734-L762
[src-finish]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L1024-L1184
[src-local-failure]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/activation.ts#L125-L162
[src-structured]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/structured.ts#L31-L155
[src-wait-children]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L247-L290
[src-depth]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/depth.ts#L18-L50
[src-pool]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/activation.ts#L15-L74
[src-config]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/index.ts#L185-L220
[src-cold-resume]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L1325-L1436
[src-schedule]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/schedule/tool-schedule/src/index.ts#L228-L238
[src-team-interrupt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/src/roster.ts#L181-L197
[src-team-roster]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/src/roster.ts#L71-L119
[src-team-send]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/src/index.ts#L223-L247
[src-team-task]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/src/task-board.ts#L98-L211
[src-codex-config]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent-codex/src/index.ts#L35-L98
[src-codex-wire]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent-codex/src/wire.ts#L32-L43
[src-claude-config]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent-claude-code/src/index.ts#L37-L114
[src-sdk-config]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent-dsh-sdk/src/index.ts#L34-L165
[test-child-approval]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/activation-policy.spec.ts#L280-L322
[test-policy-inheritance]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation-inheritance.spec.ts#L197-L293
[test-model-selection]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/tool-subagent/tests/model-selection.spec.ts#L53-L151
[test-model-settings]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/tool-subagent/tests/model-selection-settings.spec.ts#L137-L240
[test-stale-parent]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L1995-L2053
[test-interrupt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L3864-L3987
[test-pending-descendant]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L3550-L3609
[test-cleanup-result]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L3119-L3142
[test-local-failure]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L2085-L2183
[test-structured]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/structured.spec.ts#L112-L227
[test-parked]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/parked-wait.spec.ts#L98-L278
[test-acceptance]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L1975-L1992
[test-child-model]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/child-agent.spec.ts#L22-L90
[test-capacity]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation.spec.ts#L260-L459
[test-preset-generation]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/activation-presets.spec.ts#L144-L159
[test-preset-restore]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/continuation-presets.spec.ts#L107-L328
[test-schedule]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/schedule/tool-schedule/tests/tool-schedule.spec.ts#L48-L84
[test-child-schedule]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/schedule-tools.spec.ts#L93-L115
[test-team-send]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/tests/team.spec.ts#L890-L1059
[test-team-task]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/tests/team.spec.ts#L606-L681
[test-team-identity]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/tool-agent-team/tests/tool-team.spec.ts#L291-L451
