# DeepSeek Harness：请求执行链、状态所有权与控制边界补充审计

审计基线：`deepseek-ai/deepseek-harness@571902028a75c64c1d767f4ae5fd099485f0ddf0`。本轮只读源码、README 与测试，未安装依赖、启动程序或执行测试。下文“测试证据”指已存在并核读的断言资产，不表示本轮测试通过。所有源码链接固定到该 SHA。

## 1. 现有研究缺的不是更多历史事故，而是现态执行模型

现有目录已有 core-runtime、Cordis 生命周期、权限、subagent、prompt、compaction 六条纵深专题，覆盖了大量修复案例。补充本文的目的，是让这些案例能落在同一条请求链上：谁拥有事实、在哪个 await 之前取样、谁能改变决策、失败之后哪些事实已经提交。

|统一问题|已有覆盖|本篇补齐|
|---|---|---|
|核心分层|core-runtime 的五种事实与历史案例|把 Host、Agent、Session、tool、LLM、持久层沿一次请求串起来|
|角色与 behavior|persona、preset、team 分散出现|区分提示词身份、组件组合、谱系权限与实验 Team role；不虚构统一 Behavior 类|
|权限|审批/沙箱漏洞和继承历史充分|把可见工具、执行 gate、审批策略、OS 约束放回同一次调用|
|上下文|计量/压缩十二类案例充分|明确计量公式、快照时点、异步等待和非后台语义|
|主从控制|中断/清理/消息历史充分|区分接受、处理、结果、清理四个完成点|
|ACP|零散协议和外部 provider 提示|区分 ACP server 的能力与本仓 ACP 子任务 client 实际暴露的子集|

本文不重复旧提交故事，不提出 Solaris 方案。旧专题继续负责历史推演；本文负责固定版本下可以直接核验的系统说明。

## 2. 运行时分层与事实的主人

这里的核心不是一个承包所有责任的 Agent 类，而是一组 Cordis 服务与 scoped registration。官方架构说明将 `Session`、`SystemPrompt`、`ToolRegistry`、`AgentRegistry`、`AgentLoop`、`Scope`、`LLM` 分开，事件再分 durable session event、live agent event 和 capability event。[架构与 turn flow][architecture]

|层|实际模块/对象|拥有的状态|不能由它单独保证的事情|
|---|---|---|---|
|入口/传输|Host/SDK/ACP；本篇以 `AcpSession` 为完整入口例子|连接、prompt slot、模型选项、输出发送队列|它不是第二个模型执行循环|
|活跃 Agent 注册|`AgentRegistry`|SessionId→live Agent；AsyncLocalStorage initiator；factory 生命周期|同一个字符串 ID 不等于同一个被授权的活跃 Agent 对象|
|执行驱动|`ReactLoopAgent`|idle/maintenance/running phase、turn abort、activityDone、inbox、request series 基线|status=idle 不等于无维护操作；whenIdle 不等于磁盘已 flush|
|会话事实|`Session` / `SurfaceManager`|append-only 事件与有序模型可见 surface|日志 seq 不等于当前模型消息位置；append 成功不等于写盘完成|
|组合/身份|preset registry、persona、system-prompt、scope|作用域中的工具/提示词/skills 注册及 preset revision 引用|preset/plugin 运行 Host 代码，不是安全沙箱|
|执行能力|tools、approval、sandbox/provider|调用 gate、审批结果、具体执行约束|系统 prompt 中写“只读”不能替代执行端检查|
|模型输入与价格|LLM prepared call、TokenMeter、compaction|route 能力、冻结请求、每 Session 计量 fold 与摘要事务|估计 tokens 不等于 provider 精确 tokenizer；summary 不是全历史回滚|
|子任务|subagent manager/activation|准入、resident graph、continuation、资源释放|不提供跨进程 lease、全局 exactly-once mailbox|

`AgentRegistry` 的 live store 和 initiator 是实例成员，不是每次从文本“我是哪个 Agent”推断；`ReactLoopAgent` 自己创建 scope 与 inbox。[AgentRegistry][registry] [loop 构造与 phase][loop-state]

Session 的核心写接口如下；surface 类型必须额外声明加入/替换意图。输入先 lossless-JSON snapshot，再验证、冻结、commit，保存的不是调用者仍可修改的对象。[append 实现][append]

```ts
append<T extends SessionEventType>(
  type: T,
  data: SessionEventMap[T],
  ...opts: T extends SurfaceEventType ? [opts: SurfaceIntent<T>] : []
): SessionEvent<T>
```

这解决“日志到底记了哪个值”，不把多条 append 合成数据库事务，也不承诺 provider 已落盘。

## 3. 一条完整请求执行链

### 3.1 接受输入与真正开始模型请求不是同一个点

以 ACP 为入口：`AcpSession.prompt()` 先占每 Session 单一 in-flight slot，快照模型选项，异步校验/存储图片，再检查 cancellation 和活跃 Agent 身份，最后 followup 入队。选项以 inbox message id 暂存，claim 时才 pin 到 owning turn；并发配置修改作用于后续 turn。[ACP admission][acp-prompt]

普通 Agent 接口的实际映射很小，但语义不同：[send/maintenance][loop-send]

```ts
followup(input) { this.send(input, 'next-turn', true) }
steer(input)    { this.send(input, 'next-step', true) }
inject(input)   { this.send(input, 'next-step', false) }
```

因此 steering 不打断正在流式输出的模型请求；它等下一 step 边界。inject 可只停留在 inbox，不会自己唤醒模型。输入接受、inbox claim、`user/message` 进入模型 surface 是三个点，不能用“发送成功”替代“已处理”。取消后到达的 waking input 被分类到下一 turn，避免加入已 abort 的 activity。

### 3.2 turn、step、attempt 三层不是一回事

1. driver 先 append `turn/start`，再 claim input；组装 prompt/tools，await `agent/pre-step` waterfall。它可以 reject 或改写 messages。初次空输入可直接关闭 turn，不产生 step 或模型请求。
2. append `step/start`。`agent/request` waterfall 先确定配置，`llm.prepareCall()` 绑定实际 adapter。此处取消发生在用户与 system 输入准入之前。
3. 每个 attempt 刷新 runtime context；把 system 变化、用户输入、runtime context 写入 Session。初始用户输入只写一次；retry 不再次 assembly/pre-step，但会重新 derive history。
4. 写 `request/header` 与必要的 `request/context`，从 Session deriveMessages，deep-freeze 消息、数组、请求配置；保留实时 AbortSignal。开始模型 stream。
5. stream chunk 是 live frame；成功 attempt 结算成一条 `assistant/message`，失败 attempt 结算成 `assistant/attempt`。provider finish error 进入 `agent/request-error`，只有返回 retry 才同 step 重建请求。传输异常与 provider 结构化 finish error 不应混称为任意错误都会重试。
6. assistant 有 tool-call 才执行工具；无 tool-call 则 completed；max-tokens 是 turn 的 sticky outcome。工具结果或新 next-step input 使下一步继续。`agent/turn-stopping` 给插件最后续跑机会，最后 append `turn/end`。

对应实码：[turn/pre-step][loop-turn]、[attempt 与结算][loop-step]、[prepareCall][loop-prepare]、[冻结请求][loop-freeze]。失败 step 会补欠缺的 tool result，随后仍尝试 step/end、turn/end；补写失败可以形成 AggregateError，不伪装成完整结算。

### 3.3 工具执行是另一个政策管线

`executeToolCalls` 使用有界 rolling pool 与 exclusive barrier；执行可并行，结果/附加 context 按模型调用顺序提交。abort 停止新 dispatch，等待已启动调用排空。不能从“并发”推导工具副作用之间具备事务隔离。[tool scheduler][tool-calls]

`ToolRegistry.execute` 经过 scoped visible definition → pre-execute waterfall → ask resolution → monotonic guards → dispatch → post-execute → materialized result。关键原代码：[gate][tool-gate]

```ts
const gate = await this.ctx.waterfall(
  carrier, 'tools/pre-execute', exec,
  () => Promise.resolve<PreToolDecision>({ kind: 'allow' }),
)
const askResolution = gate.kind === 'ask'
  ? await this.serviceAsk(exec, gate)
  : { decision: gate, approvalCancelled: false }
```

“默认 allow”是这个 extension fallback，不表示所有能力不受限制：已组合的 policy、执行 guard 和底层沙箱仍可拒绝。反过来，不能把插件化架构说成内核天然零信任；可信 Host 插件本身可以运行任意 Host 代码。

### 3.4 输出结束与整个请求结束

ACP 不在首次 root `turn/end` 就回 prompt response。它循环等待 root idle、managed children、按序 outputTail；排空输出期间又启动的 root 工作仍归当前 interval。取消拥有独立 settlement promise，避免等待后来子消息启动的新工作。[ACP settlement][acp-settle]

这使“模型说完”“子任务完成”“输出已送出”“scope 释放”“persistence flush”成为可区分的完成点。显式 `session/close` 还要 cancel、drain descendants、flush、dispose 本 Session scope，不关闭其他 session。[ACP close][acp-close]

## 4. role、behavior 与权限：不要将近似概念合并

### 4.1 本版本没有需要假设的统一 Role→Behavior 调度层

在上述 core Agent、subagent seam 与 preset 实现中，不存在一个统一的 Behavior 对象，把人格、工具、授权、调度全部包起来。可对应的实际概念是：

- **persona**：`prefix/suffix/complete/includeRuntimeContext`，写入 scoped system-prompt registry。它改变模型身份文本；complete 可只保留 persona prefix，但不是改变权限。[persona 配置与 apply][persona]
- **preset**：一组 Cordis child plugin composition。现存 Agent 持有选定 revision，新 Agent 可使用更新定义；重启后按 preset ID 解析当前定义，不保留旧实现。preset 不是安全 sandbox。[preset 语义][preset]
- **行为扩展**：`agent/pre-step`、`agent/request`、`agent/request-error`、`agent/turn-stopping`、tools waterfall 等明确扩展点，不需要修改循环才能加策略。
- **委派身份**：parentSession、delegationDepth、精确 live Agent、resident Activation 与 ancestry。这些是执行端授权依据；`origin:'subagent'` 只作导航分类。[child metadata][child-meta]
- **Team role**：实验 `agent-team` 有真实 `lead | teammate`，Lead 创建 continuable direct children。它是可选协调功能，不能推广为所有 Agent 的通用角色系统。[Team 入口][team]

### 4.2 权限至少四个轴

1. **能力暴露**：scope/preset/tool restriction 决定工具是否可见及可调用。文本描述不是 enforcement。
2. **动作审批**：approval service 决定 ask；`never` 在 service 决策内部直接 rejected，listener 无法通过排序抢在它前面放行。asked/decided 对记入 owning turn。[approval][approval]
3. **执行约束**：sandbox mode / 文件系统 / 子进程 provider 决定操作能访问的执行世界。一次审批结果不是持久进程的通用 capability。
4. **控制授权**：能否给另一个 Agent 发信或 interrupt，依赖真实 live identity 与谱系，不等于它能访问哪些文件。

### 4.3 本地子 Agent 的继承是一次快照，不是永久同步

`captureDelegatedPolicyOverrides(parent)` 要在 child start 的首次 await 前同步调用。继承父 Session 的显式 sandbox override；不复制 deployment defaults 或 one-shot grant。approval 服务存在时固定 `never`；Auto/Full access permission preset 身份可被记录。事件写入 fork seed 之后，覆盖 seed 中陈旧策略。[继承与落日志][policy]

```ts
return {
  permissionPreset: preset === 'auto' || preset === 'danger-full-access' ? preset : undefined,
  sandboxMode: parent.ctx.get('sandboxPolicy')?.overrideOf(parent.session),
  approvalPolicy: parent.ctx.get('approval') === undefined ? undefined : 'never',
}
```

要准确表述为“不能自行取得需要新审批的扩权”，而非“子 Agent 永远只读”：若继承的是 Full access，已有可执行范围仍可能很宽；若服务未组合，该服务也没有被神奇补上。父亲之后切换策略不追溯修改这次捕获；Host 后续写入新 policy 事件仍可改变有效状态。

模型 route 另有继承逻辑：读取父最新 request header 的 provider/model/reasoning effort，creation options 保留 maxTokens fallback；显式换 route 而没指定 effort 时清除旧 route 的 effort。它与权限继承不是一个字段。[options resolution][child-options]

## 5. 上下文：价格、异步压缩与快照一致性

### 5.1 输入的可重建性与价格的近似性

Session append-only log、当前 surface、provider 实际 wire messages 是三层。surface replacement 不删除原日志；`deriveMessages()` 应用 projection。system prompt 也是 surface node，tools schema 在 request header。runtime context 在每 attempt admission 刷新，不只是初次 assembly 捕获。[loop-step][loop-step] [loop-freeze][loop-freeze]

TokenMeter 单服务下为每 Session 保留 WeakMap fold；measure() catch up durable tail，按 route 为当前 surface 重定价并返回 detached deeply immutable snapshot。其每次测量会复制位置节点，复杂度 O(surface)，不能因 UI checkpoint 有界而声称整体计量 O(1)。[measure][meter]

- 文本采用 `CHARS_PER_TOKEN=4`，content block overhead=4、role overhead=4；这是启发式而非 tokenizer。[estimator][estimate]
- 路由图像价格替换结构性 image ref 估计；文件按实际 request file-handle 文本重计。相同图片出现两次按 occurrence 计价。[route price][route-price]
- 只有 canonical request envelope 相同，且 provider usage 不小于该成功请求完整 heuristic anchor，才用 usage baseline；否则用完整估计。总量为 `max(0, baseline + signed surface delta)`。[meter][meter]

### 5.2 预算不是 contextWindow × 一个比例

设 W=窗口、O=输出预留、H=摘要 headroom，阈值为 `floor(min(W × thresholdRatio, W - O - H))`；retainRatio 基于 W-O 而不是 W。非正预算与 retain≥threshold 被拒绝。[resolveCompactSpec][budget]

pressure 路径先读上一已记录 routed request；首次没有 route header 时返回 null。先达到阈值才可执行 model-free prune，然后重计、选择 balanced 历史区域、摘要、重计；超过配置的 summary 次数仍超阈值就抛错。overflow 路径来自 provider 的明确 context-window error，绕过正常 threshold/retained-tail 策略。单个巨大新输入不能靠预先压缩旧历史保证成功。[automatic policy][compact-auto]

### 5.3 “async”确实存在，但不是后台边生成边压缩

- 自动 pressure compaction 在 `agent/pre-step` 内 `await compactIfNeeded()`；当前 Agent 下一次模型请求等待它。
- overflow recovery 在 `agent/request-error` 内 await；修复后同 step 重建请求。没有 durable replacement progress 就不应循环 retry。
- 手动 `compactNow()` 使用 `agent.runMaintenance()`，占用 next-turn admission。期间新消息可以接受并排队，不能开始模型 turn。维护状态对外仍可显示 idle。
- summarizer 是异步 LLM 调用，不阻塞进程其他 Agent 的事件循环；这与“同一个 Agent 继续生成而后台压缩旧上下文”是不同并发承诺。本基线没有从这些入口实现后者。

代码直接可见 `await` 和 maintenance reservation：[auto hooks][compact-hooks]、[manual][compact-manual]、[phase][loop-send]。现有专题的快照竞态不应被误读为已实现 speculative/background compaction。

### 5.4 快照、提交与失败的精确边界

`compactSurfaceRegion()` 在第一次 await 前写 `compaction/start`，选区/measurement 成为摘要输入快照。摘要回来之后再次校验，再提交 summary/replacement，写 end，手动路径最后 await flush。[transaction][compact-region]

自动 whole-surface check 对当前完整 priced nodes 做深比较；手动 selected-span check 验证区间仍有效、连续、完整 seq 序列相同，且所选节点价格相同。手动选区外 append 可以保留，不把所有 logRevision 变化都当冲突；不能只比较起止端点。[stability][compact-stability]

失败需要分层解释：

|位置|已发生事实|上层行为|
|---|---|---|
|pressure summary 失败|可能已有 model-free prune|记录 warning，继续 turn；不承诺回滚 prune|
|overflow summary 失败|若 replaceGeneration 已推进，已有可重试的新 surface|有界 retry；否则保留原请求错误|
|summary 成功但选区变动|摘要结果已产生，替换尚未获准|拒绝 stale commit，写失败 end（若能写）|
|body/end 提交失败|可能已有部分日志事实|报告 commit failure；不宣称无副作用|
|flush 失败|内存 body/end 可能完整|manual persistence error；不能当成功耐久化|
|flush 中取消|可能已提交，仍需等待 flush 收尾|取消不等于撤销已记录 replacement|

压缩前后的新 request series、runtime context 恢复、图片 offload、孤儿 bracket 和摘要收缩检查的历史原因，见既有 `context-and-compaction.md`，本篇不再重复案例。

## 6. 主从消息、控制与结果通道

本地 continuable provider 只通过 `prepareContinuable()` 返回 detached seed 数据；manager 拥有 identity reservation、Agent 创建、composition、inbox delivery、cold resume、dispose。外部 provider 则通过 `start()` 返回一次性 `SubagentRun`。`inheritsParentContext` 只描述父已完成历史前缀，不代表权限、工具和服务继承。[provider 类型][subagent-types]

三个最小接口说明边界：

```ts
sendMessage(sender: Agent, targetId: SessionId, content: ContentBlock[],
            options: SubagentSendMessageOptions): Promise<MessageId>
interrupt(targetSessionId: SessionId, authority: SubagentInterruptAuthority): void
// Activation.result: Promise<SubagentResult>; dispose(): Promise<void>
```

- **消息通道**：exact live sender → direct continuable child；resident continuable child → live direct parent。成功返回 accepted inbox identity，不是答案、处理回执或 exactly-once guarantee。child 不活跃可经普通 continuation cold-resume；“日志 header 曾说自己有父亲”不足以让非 resident child 向父发信。[sendMessage][message]
- **人类控制通道**：queuePrompt→followup 开新 turn；steerPrompt→steer 下一 step。浏览器控制校验 parent/child id 和 queue/steer enum，与 model-authored source 分开。[control/queue][control]
- **interrupt 通道**：授权祖先可中断后代，但必须是 exact live Agent，且 ancestry 包含它。本地只 cancel 当前 activity、keepInbox；不等于 dispose 子树。外部一次性 run abort 后走 disposal，不能继续发后续消息。[interrupt][interrupt]
- **结果通道**：activation result 与 dispose 有不同故障语义。成功捕获的答案不应被 teardown failure 改成“没有答案”；模型/transport 失败可表现为 `stopReason:'error'` 与 partial output，基础设施异常可 reject。[result 类型][subagent-types]
- **Team peer 通道**：实验 Team 用独立 membership/Lead 授权协调成员 inbox；没有给普通 `sendMessage` 开任意 sibling 地址。实际投递给 Lead 时直接 `root.steer`，投递给 teammate 时以 root 作为授权 parent 调用 `steerHostSubagentPrompt`；消息 source 仍记录原 senderSessionId。Team 的共享 roster/task 与控制逻辑不等于共享模型上下文或共享所有权限。[Team][team] [peer 投递][team-send]

当前限制必须一起保留：外部 children 不接 followup；父亲缺席没有 durable parent mailbox；Activation 所有权为进程内；不存在跨进程 lease 协调；接受后尚未写入日志/持久完成的输入存在 crash-loss 窗口。README 明确没有 exactly-once 承诺。不要把 Session 可 resume 解释成跨进程可靠消息队列。[明确限制][subagent-limit]

## 7. ACP 的实际边界：两端能力不对称

### 7.1 server 是可信 automation controller 接口

`packages/acp/acp` 用 JSON-RPC stdio 暴露标准 ACP。initialize 声明 image 条件支持、HTTP MCP、session list/resume/close；`authMethods:[]`，authenticate 立即成功。它不是多租户鉴权网关。[initialize][acp-init]

客户端可以配置 stdio MCP 绝对命令/env 或 HTTP MCP URL/headers，这本身是受信任控制器的授权面。不能仅因为协议“标准”就把任意远端客户端放到该入口。每 Session 持有 Agent handle、模型控制器、prompt slot、output queue、close operation。[server contract][acp-readme]

审批是独立反向请求 `session/request_permission`，server 只提供 allow-once/reject-once，未知 option 一律 reject；permission request 先等之前的 tool update 排空，以便 wire 中有对应 toolCallId。审批选择不是模型自然语言内容，也不自动写成永久 grant。[approval bridge][acp-approval]

server 支持多 Session 复用一连接；单 Session 一次一个 prompt。支持持久 list/resume，resume 不 replay 历史 updates。它不支持 session/load、删除、fork、additional directories、modes、commands、plans、terminals、client filesystem、elicitation；MCP resources/prompts 没有消费者。[协议清单][acp-readme]

### 7.2 subagent-acp 是更窄的一次性 client provider

不能从 server 支持 resume 推导 `subagent-acp` 已实现 remote continuable children。本仓 `AcpProvider` 的 capability 为：

```ts
{ agentOptions: false, agentPreset: false, outputSchema: false, depthLimit: false }
inheritsParentContext = false
```

它每次 spawn 配置好的 command/args，传 cwd 和经过处理的 env，启动一个新远端 Session。没有 `prepareContinuable`，因此没有本地 child Session 和后续 inbox continuation。[client capability][acp-provider]

其 permission policy 默认 reject；显式 allow 时选择远端提供的第一个 allow_once **或 allow_always**。这与 server 只发一次性选项不矛盾：client 可以连接其他 ACP server。此处也没有把问题转给人类，更没有继承本地父 Session 的 `approval/policy:'never'` 或完整 sandbox 设置。[client permission][acp-client-permission]

因此 ACP 提供的是跨进程任务控制/语义输出/机器权限问答，不是任意 Agent 间统一消息总线。是否隔离文件系统、是否拥有密钥、是否允许网络，由远端进程的配置和执行约束决定；协议名不能证明本地权限模型原封不动跨了进程。

## 8. 可复核测试与尚不能据此声称的保证

|行为|固定版本测试证据|证明范围|
|---|---|---|
|请求消息冻结但 signal 保持实时|[request-freeze.spec.ts][test-freeze]|内存快照/取消；不证明 provider wire 完全相同|
|维护期间入队、flush 后才能 next turn|[manual-compaction 264–305][test-maintenance]|单 Agent admission 排序；不是 background generation|
|选区中间替换、晚 microtask、价格变化被拒绝|[manual-compaction 537–681][test-stable]|commit 前重新校验；不证明跨进程 CAS|
|继承策略先于 async child creation、fork 覆盖旧 seed、子审批拒绝|[activation-policy 135–310][test-policy]|本地 DSH creation 路径；不覆盖外部 provider|
|ACP 输出排空、图片缺失失败、失败 turn 不发 partial chunks|[turns 132–194][test-output]|committed semantic delivery；不是 raw token stream replay|
|ACP 单 Session prompt slot 与 admission 取消|[turns 318–385][test-slot]|并发 admission；不保证第三方 client 正确|
|ACP cancellation 不等待后来 child 工作|[turns 613–692][test-cancel]|activity ownership；不把 cancel 当整个树销毁|
|ACP 两个 Session 互不取消|[multi-session][test-multi]|同连接隔离；不证明 OS 资源隔离|
|未知审批选项/客户端错误 fail closed|[approval.spec.ts][test-approval]|ACP bridge 路径；不能推导所有工具都经过 ask|

**证据缺口与适用条件。** 本次没有动态验证真实 provider token 数、cache hit、摘要语义质量、磁盘故障恢复概率、实际 OS sandbox 效力或第三方 ACP 实现。源码支持的是请求可重建、明确 ownership、局部事务/一致性检查和可组合扩展；不支持“任何插件都不能越权”“一切异步工作可跨进程恢复”“压缩完全后台化”“消息 exactly-once”这些更强断言。

还应保留上游明确承认的限制：active root context shutdown 可能让最终 turn/end 只在内存，teardown 完成不保证保存；loop 无内建 turn budget；工具并行 classification 是 unary，依赖兄弟调用/资源比较的安全性必须保持 exclusive。[loop limitations][loop-limits]

这些机制适用于可信插件、明确单进程 owner、可重放日志与 provider capability 可查询的环境。不同进程/不同厂商 harness 的权限与生命周期不自动等价；部署需要什么隔离强度，应根据实际 provider 与 transport 配置验证，而不能由 Agent 或 ACP 名称推导。

## 固定版本引用

[architecture]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/docs/architecture.md#L40-L146
[registry]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent/src/index.ts#L245-L340
[loop-state]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L39-L148
[append]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/session/src/index.ts#L780-L826
[acp-prompt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/src/session.ts#L240-L335
[loop-send]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L150-L234
[loop-turn]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L267-L397
[loop-step]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L400-L560
[loop-prepare]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L563-L612
[loop-freeze]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L615-L705
[tool-calls]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/tool-calls.ts#L1-L165
[tool-gate]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts#L1491-L1546
[acp-settle]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/src/session.ts#L515-L562
[acp-close]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/src/session.ts#L443-L490
[persona]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/persona/src/index.ts#L29-L75
[preset]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/preset/agent-preset-registry/README.md#L50-L109
[child-meta]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/child-agent.ts#L121-L153
[team]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/src/index.ts#L125-L159
[approval]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/interaction/user-approval/src/index.ts#L215-L278
[policy]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/child-agent.ts#L220-L278
[child-options]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/child-agent.ts#L60-L118
[meter]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/index.ts#L100-L191
[estimate]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/estimate.ts#L1-L100
[route-price]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/llm/token-meter/src/route-pricing.ts#L23-L75
[budget]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/config.ts#L141-L208
[compact-auto]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L269-L346
[compact-hooks]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L148-L234
[compact-manual]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L383-L434
[compact-region]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L173-L275
[compact-stability]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/region.ts#L430-L467
[subagent-types]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/types.ts#L32-L356
[message]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L533-L574
[control]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L576-L627
[interrupt]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/src/manager.ts#L178-L227
[subagent-limit]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/README.md#L197-L225
[acp-init]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/src/index.ts#L179-L218
[acp-readme]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/README.md#L62-L124
[acp-approval]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/src/index.ts#L156-L176
[acp-provider]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent-acp/src/index.ts#L78-L112
[acp-client-permission]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent-acp/src/run.ts#L430-L450
[test-freeze]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/tests/request-freeze.spec.ts#L46-L230
[test-maintenance]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L264-L305
[test-stable]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/tests/manual-compaction.spec.ts#L537-L681
[test-policy]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/subagent/subagent/tests/activation-policy.spec.ts#L135-L310
[test-output]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/tests/turns.spec.ts#L132-L194
[test-slot]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/tests/turns.spec.ts#L318-L385
[test-cancel]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/tests/turns.spec.ts#L613-L692
[test-multi]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/tests/multi-session.spec.ts#L25-L88
[test-approval]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/acp/acp/tests/approval.spec.ts#L29-L93
[loop-limits]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/README.md#L208-L220
[team-send]: https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/experimental/agent-team/src/index.ts#L225-L247
