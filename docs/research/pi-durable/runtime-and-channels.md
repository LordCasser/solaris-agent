# Pi Durable：状态归属、主从交互与运行控制

固定 SHA：`9a3ca68bda4db67efc506ec114bffe64635e8569`；日期 2026-10-16。只读静态研究，未安装、启动或运行上游软件/测试。异步压缩的全部预算、快照、仲裁、恢复与历史证据见 [context-and-compaction.md](context-and-compaction.md)。本文补足其运行内核和交互边界，不提供 Solaris 方案。

## 1. 核心对象不是一个 Agent 类包办

| 对象/类型 | 真正拥有的状态 | 不应误称 |
|---|---|---|
| Session / Storage | 原子 commit、递增 Seq、conversation/entry/task/submission/document 表及观察发布 | 不是一个模型回合 |
| ConversationRecord / Conversation | 会话身份、fork/owner 关系；通过 handle 提交、配置、读取上下文、取消 | 不是 task；handle 是无状态引用 |
| AgentState / AgentDoc | 每会话的 model、thinking、cwd、instructions、extensions/tool selections；按 registry 与 settings 解出 Agent | 不是 conversation transcript |
| EntryRecord | append-only transcript 事实及可选 model、head、edits、data | 不是全部都进入模型 |
| SubmissionRecord / InboxDoc | 外部输入或被动 write 的 admission、排队、placement、answer settlement | 不等于模型已经响应 |
| LiveDoc / LiveState | run.taskId+inputs、当前 generation partial、tool slots、compactions/failure | 不是全部执行过程唯一真相 |
| TaskRecord / TaskDefinition | 持久化 input/checkpoint、owner/background、abort mark、outcome；运行 definition 在 registry | 不是 plan step，也不必是 Agent |
| DocToken / DocumentRecord | 有类型、有 scope/history/fork/version 的业务 JSON 状态，事务内改 Draft | 不是 prompt，也不是 task checkpoint 的别名 |

[公开核心类型](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L20-L60)、[TaskRuntime/TaskDefinition](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L137-L299)、[Conversation 与 Harness](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts#L639-L740)、[AgentDoc](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L42-L51)。

当前源码没有叫 `DurableDocument` 的导出类。历史论述里的 DurableDocument 可作为概念名，若写当前 API 应用 `defineDoc`、`DocToken`、`DocumentRecord`、`tx.doc` 等实际名称。当前也没有内建名为 Subagent 的核心状态机；下文的 subagent 是官方示例使用这些 primitives 组装的产品能力。

## 2. 一次输入的完整执行链

1. 宿主 `Harness.open(storage, {models, registry, settings, env}, context)`；scheduler 载入未终结 task，按配置启用运行。获取 root 或已有 conversation。
2. `conversation.submit({type:'input',content,requestId,whenBusy},ctx)` 调 `Submissions.submit`，唤醒调度并进 Session 事务。requestId 在会话内去重；已有相同 ID 同 type 返回原 submission，不重复 append，也不比较新的 content 是否相同。
3. idle：追加 user entry，submission 状态 placed，创建 `pi.generation`，LiveDoc.run 保存 taskId 和输入 submission IDs。busy：reject 模式抛 ConversationBusy，否则存 queued submission + InboxDoc item，等待边界。
4. generation.prepare 解 agent、渲染 section、计划 system diff，判断压缩阈值。把 model/thinking/streamOptions/cutoff 存入 request checkpoint；本次请求的历史上限因此固定。
5. request 重建 context at cutoff，执行 beforeRequest hooks，streamSimple；partial 默认至多约每 100ms 提交一次，最多一笔 partial commit 在途。finally 等它收束，避免旧 partial 在最终结果后覆盖。
6. classify：deferred 存 handle/pollAt，进入 poll；toolUse+calls 进入工具轮；stop/length（或无调用的 toolUse）形成 answer；明确 overflow 可能进入 blocking compaction；可重试普通 error 存 retry/until；其它失败结束 run。
7. 工具轮先 append assistant，再按请求时 offered tools 检查工具名。未提供的调用直接产生 tool_unavailable；其它每个创建 generation-owned ToolTask。默认可并发，设置 sequential 或任一实际工具 executionMode=sequential 会串行逐个启动。
8. 工具全部终结后 afterTools，收集 ToolControl，应用 postTools/final boundary，再创建下一 generation 或结束 run。用户输入的 submission 在 final answer 时才变 done，指向 answer entry。

[admission](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/submissions.ts#L161-L241)、[prepare/request/poll/tools](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L118-L263)、[stream partial](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L390-L436)、[工具轮与 handover](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L572-L715)。

一个用户 run 可以跨很多 GenerationTask；`live.run.inputs` 随 handOver 转交，而不是每次模型回复都另起一个用户任务。工具轮通过 ownership 等待所有普通子工作终结，再按工具结果推进。

### 工具执行先记录 intent，再产生外部 effect

ToolTask 初始 call phase：解析工具 → prepareArguments → 参数验证 → beforeTool（可阻止/改参数）→ 再验证 → 提交 checkpoint `{phase:'execute',arguments:final,replay:tool.replay ?? 'unsafe'}` → 实际 run → afterTool → settle。正常路径在同一 call handler 执行到底；execute phase 专供重启恢复。

恢复只有“已存 replay 与当前工具 replay 都是 safe”才重跑；否则以 interrupted 结果收束，说明可能已部分执行。它不能知道一个远端 side effect 是在 crash 前成功还是没发生。beforeTool 并不在 execute 恢复分支重新跑一遍；调用意图采用已保存最终参数，但当前工具仍需能解析到且允许 safe replay。[工具状态机](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/tool.ts#L107-L198)。

## 3. Task 是显式持久化状态机

真实定义核心：

```ts
export type TaskDefinition<I, S extends { phase: string }, R, H extends object> = {
  readonly name: string;
  readonly version: number;
  initial(input: I): S;
  readonly phases: {
    readonly [P in S["phase"]]: PhaseHandler<I, Extract<S, { phase: P }>, S, R, H>;
  };
  abort(task: RunningTask<I, S, R>, runtime: TaskRuntime<I, S, R, H>, context: Context): Promise<void>;
  // 可选 migrate / hooks，完整定义见源码
};
```

以上摘录省略可选字段，来源：[types.ts 243–265](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/types.ts#L243-L265)。phase 必须 commit 变化 checkpoint、waiting 或 terminal；返回而未产生 durable progress 会 fault，不是调度器猜测“还要再跑”。

状态线：pending 被 reserve 成 running；phase 可保持 running 推进 checkpoint、waiting(on,policy)、或给出 terminal。若 task 的普通 owned work 仍活着，terminal outcome 暂存为 completing，等 work 排空才真正 terminal。failed/faulted/orphaned/aborted 与 completed 分开。只等某个 on 子集不等于只对该子集负生命周期责任。[状态提交与 validation](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1446-L1530)。

Scheduler 所有状态判定与写入在 Session line 串行化；handler、模型调用、join 在 line 外。Invocation 结束时令旧 runtime 操作失效、signal abort、关闭本 invocation 的 watches。每次 gated commit 重新检验 live record，禁止旧异步 continuation 在 task 已结束或取消后写入。

重启时 running→pending，保留 checkpoint；waiting/completing 仍按持久化依赖恢复。close 只是停止 invocation，不自动把任务标失败；显式 abort 有持久化 abortRequested。definition 缺失、存储版本比当前 definition 新或迁移失败会 blocked；需要人工终止而不能解析 definition 时可 orphaned，不能泛称“丢失插件就自动恢复”。[open](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L294-L336)、[reserve/resolve](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1133-L1227)、[phase 边界](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1317-L1384)。

## 4. 三种“关系”必须分别看

### 4.1 ownership：谁负责生命周期

task 的 parent 是 owner task 或其 conversation；conversation 可以 ownerless，或由一个 task 拥有；组成交替 task/conversation 树。task-owned 子 task 必须同会话，conversation-owned task 才能 background。background 是普通 abort/idle/完成责任遍历的边界，不代表没有 owner。

取消先持久化意图，再 cascade 到普通 owned work；abort handler 自底向上等子工作结束才运行。父 task 提前返回也会 completing 等收尾。background anchor 可让下属 conversation 跨父 Agent 回合继续活着。

### 4.2 waiting.on：这一阶段在等谁

allSettled 可以等其它已有 task，但必须无 wait cycle。failFast 只能等本 task 直接拥有的 tasks；一个失败会取消同一等待集合里的其它 live member。检测图同时包含显式 wait 边与 ordinary owned-work hold 边，不只是检查是不是祖先。

### 4.3 authority：谁有权操作谁

ownership 本身不是访问控制 capability。trusted Session code 持有 token 与 owner/key 就可以观察任何相应 doc；runtime.conversation(id) 是存在性与 invocation lifetime 约束，不是只能取自己 child 的沙箱。`abortOwned` 这个特定便捷方法确实校验 record.owner===invocation.taskId；不能由这个局部校验推导全 API 都有 subtree ACL。

[ownership 设计实现](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L177-L197)、[abort/idle](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L397-L430)、[wait cycle](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/scheduler.ts#L1472-L1576)、[无 subtree permission 的规范声明](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/docs/spec.md#L4481-L4485)。

## 5. 主从 Agent 的两种官方接法

### 前台：tool call 包住整个 child 生命周期

示例 22 的 Subagent extension 添加 `subagent(task)` 工具：
- api.commit 扫 ownerTaskId=api.taskId 的已有 child；没有才 createConversation ownership=当前 tool task。
- child 初始复制主会话 Agent 配置，再移除 Subagent extension，避免其再次调用该工具。复制的是配置，不等于复制父 conversation 全部历史。
- api.details 暴露 conversationId 让 UI attach。
- `handle.submit({type:'input',content:task,requestId:'subagent:'+api.taskId}).wait()`。
- 从 answer entry 取 text，成为父工具 output。父工具 abort 会沿 ownership 停止 child。

replay=safe 的依据是按 owner 找回 child、按 requestId 找回 submission，不是 async/await 自动持久化。[示例 22](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/22-subagent-foreground.ts#L43-L79)。

### 后台：anchor + reporter + 普通 input 通道

示例 23 的产品层定义：
- `Subagents` 是 conversation-scoped、latest、fork initial 的 doc，agents[name] 保存 conversationId 与已回报 answer IDs，reporters 保存任务索引。
- background `Anchor` 任务立即完成，但保持 ownership 记录；child conversation 由它拥有，因此父普通 Esc/idle traversal 在 anchor 边界停下。
- background `Reporter` task 有 deliver 与 report 两阶段。deliver 向 child submit input；忙时 followUp=false 是 steer，true 是 followUp。requestId=`subagent:${reporter.id}`。
- 等 child submission done 后，在事务里检查 answer ID 是否已 reported；记录它并把待回报文本写进 reporter checkpoint。
- report 向 main 以 followUp input 提交文本，requestId=`subagent-report:${reporter.id}`；主空闲即启动新回合，主忙时等答完。父端并没有一个特殊高权限 “subagent-result” role；示例是带 `[subagent ...]` 文本的 user input。
- spawn/send/stop/status 是这一个示例工具的 action，而不是核心 Harness 自带的四条 Agent RPC。stop 调 child.abort，中止当前工作、撤掉 queued inputs，conversation 仍可复用。

[后台数据与 anchor](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/23-subagent-background.ts#L38-L76)、[reporter](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/23-subagent-background.ts#L77-L126)、[工具动作](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/23-subagent-background.ts#L132-L211)。

特别边界：该管理工具 replay=unsafe，因为重启重做 stop 可能误停新的工作。报告若在主 Esc 前已排队会随其它 input 被撤；若 Esc 后才到，仍可启动新回合。幂等是对同 requestId 的 admission 和 answer 去重，不是任意消息投递系统的 exactly-once。

## 6. 消息、观察和控制不是同一通道

| 通道 | 实际形式 | 生效点/语义 |
|---|---|---|
| 输入/Agent 间通信 | SubmissionDraft type=input，whenBusy=steer/followUp/reject | idle 立即开始；steer 在 postTools，followUp 在 final |
| 被动历史变更 | type=write + EntryDraft（model/head/edits） | busy 排队；display-only 通常可立即写 |
| 输出给调用程序 | tool result output/details、nested tool result doc、TaskOutcome | nested result 不直接入模型 transcript，caller 决定投影 |
| 控制当前 run | ToolControl terminate/handoff/addTools；onYield continuation | 工具轮结束或 final；不是立即随文本触发 |
| 程序配置 | conversation.configure / configure(tx,...) | 更新 AgentDoc；在新的 resolve/request 边界生效 |
| 生命周期控制 | abortTask、Conversation.abort、Submission.abort | 分别针对 task、ordinary ownership scope、尚未 placed 的单个 submission |
| UI 观察 | watchEvents、Conversation.watch/viewState、taskGraph、watchDoc | committed snapshot+delta；观察不是输入，不自动让模型看到 doc |

`terminate` 必须本轮每个调用（包括没有 task 的 unavailable 调用）都要求终止，才结束；最后一个按 call-order 的 handoff 胜出，写 ResetEntry(head:self)；addTools 影响后续 Agent 可见工具。onYield 只有本次 final boundary 未选 user input 且没有 reset 才追加 continuation 接续 run。[工具控制归约](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L532-L571)、[工具轮控制](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/generation.ts#L630-L686)。

## 7. Document 与 Plan：业务状态如何落地

`defineDoc` 返回带 definition 的 typed token。地址是 kind + scope(session/conversation/task) + ownerId + optional family key；singleton 与 keyed family 分开。conversation doc 必须选择 history=latest 或 rewindable，以及 fork=current/initial（rewindable 还允许 asOf）。version/migrate 管数据格式，不自动迁移 task definition。[定义/地址/版本检查](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/documents.ts#L39-L208)。

事务内 `await tx.doc(token, owner)` 获取 tracked Draft；同一事务重复取得相同 address 复用 acquisition。提交前 prepare 撤销 drafts，生成 base/delta plan；Storage 成功后才 adopt tracker、发布 committed value/ops；失败 discard prepared changes。因此同一事务可以原子修改 doc、追加 entry、改变 task checkpoint。这里的“共享状态”是程序可订阅的一致提交状态，不是让多个 LLM 直接共享可变内存。[draft acquisition](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/transaction.ts#L512-L540)、[prepare/adopt](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/transaction.ts#L680-L753)。

示例 27 的全部 Plan 数据结构只是：

```ts
const PlanDoc = defineDoc<{ steps: string[] }>({
  kind: "app.plan", version: 1, scope: "conversation",
  history: "rewindable", fork: "asOf", initial: () => ({ steps: [] }),
});
```

submit_plan 的 api.commit 将 steps=args.steps；返回 control.terminate=true。plan mode 选择 Plan extension，工具仅 read 与 submit_plan；退出把 extensions/tools 设 null 回宿主默认，再由宿主提交 “Go ahead.”。[完整关键段](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/27-plan-mode.ts#L28-L100)。

这不是“每个计划步骤绑定一个 Durable Task”：没有 step ID/owner/status/dependency、审批版本或 step-completion reducer。该示例也未定义 render PlanDoc 内容的 section；宿主通过 snapshot 读取打印 plan，LLM 能看到提交工具参数所在历史，但不能由此宣称 Doc 自动重新注入压缩后的模型上下文。若应用需要模型重新读 doc，必须显式工具读取或 section render；若 UI 要实时展示，必须显式订阅。

## 8. 权限边界与 ACP：能证实什么

### 已实现的选择/校验

- selected extensions → tools filter → callers(model/tools) → modelTools filter/deferred，决定 offered 与内部 callable 集合。
- generation 按请求 messages 里的工具清单校验该模型当时是否被提供此工具；ToolTask 执行时还按当前 phase Agent resolve，工具被卸载/移除会 unavailable。
- 参数 schema、beforeTool block/arguments、二次验证是真实执行前拦截。
- runtime invocation fencing、owned-child abort 校验、Session owner consistency、wait-cycle validation 保护运行内核的一致性。

这些不等于多租户安全隔离。扩展在 trusted host 代码里运行；工具过滤是模型入口能力选择，不防恶意扩展自行做外部 I/O。规范直说 ownership 不是 ACL、trusted Session code 无额外 subtree permission system，guard extension 如果未被选中就不会运行；没有 registry-wide 不可绕过 guard。[选择](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts#L182-L260)、[guard 边界](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/docs/spec.md#L5299-L5307)。

### 与异步摘要的关系

摘要 pin modelRef/settings/firstKept/tail 是为了重放相同范围；应用 summary 时只检查 head 不倒退，不校验“摘要创建时的授权集合与现在相等”。更换模型不主动废弃在途摘要；新的 model definition 仍由 registry 按 pin ref 解析。并发 edits 的局限见配套文档；不能用 Grow 的 surface/authority/model 身份二次验证术语代替 Pi 的 head stale rule。

### ACP 是否存在

本轮对固定 checkout 的仓库文本（排除 lock/generated model 大表）搜索 `\bACP\b` / `Agent Client Protocol` 未发现实现；durable/coding-agent 的 src、docs 也无匹配。因此能下的结论是：所查固定源码没有可定位的 ACP adapter/transport/协议生命周期，本文不能给它虚构 ACP 权限握手或 session/update 机制。Pi 的 in-process Conversation/Task API、coding-agent RPC、Chord replicated-state/RPC 与 ACP 是不同层次；“不在该快照中”不等于社区永远没有其它 ACP 集成。

## 9. 恢复、主从关系演进的历史校准

[eb2fce43d22cb41771c4538e0c9f5e9614e5e2a1，2026-10-12](https://github.com/earendil-works/pi/commit/eb2fce43d22cb41771c4538e0c9f5e9614e5e2a1) 的实际 diff 用 wait-for graph cycle 检查替换旧 owner-chain 规则，允许 background task 在无环时等待其 conversation owner；新增 structured tests。因此旧版文档若写“绝对禁止等祖先”，不能无条件沿用到固定 SHA。

[ea448f454（2026-10-10）历史路径](https://github.com/earendil-works/pi/commit/ea448f454af474f3e2fe9733b331e17b0662f5d6) 的主题是按 live work 限制 ownership index；[cb4375493（2026-10-10）](https://github.com/earendil-works/pi/commit/cb437549318e06de1c3b00786f84236a0a4c896e) 避免每个 pass 扫全部 live task。这些是内存/调度成本演进，不能误写成权限增强。恢复工具 safe/unsafe 与在途热替换仍应按当前源码逐条判断。

## 10. 可复核但未运行的测试路径

- `test/harness-compaction.test.ts`：预算、配对、head 仲裁、重启、原子失败；精确断言见配套文档。
- `test/harness-structured.test.ts`：ownership hold、等待依赖及 wait-cycle 修复覆盖。
- `test/harness-ownership.test.ts`、`harness-cancellation-barrier.test.ts`：ownership 和持久化取消边界。
- `test/harness-tools-recovery.test.ts`、`harness-generation-recovery.test.ts`：intent/checkpoint 恢复。
- `test/harness-callers.test.ts`：model 与 nested-tool caller 的暴露集合。
- `test/session-documents.test.ts`、`session-forks.test.ts`：Doc 与 fork semantics。

这里列后五组仅作复验入口，不把未逐项分析的全部测试概括成“保证已验证”。本文最强证据仍是引用的核心实现、具体 compaction 断言和对应历史 diff。
