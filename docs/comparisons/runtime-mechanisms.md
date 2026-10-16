# Agent 运行机制：从请求接纳到压缩、授权与跨 Agent 控制

本专题补充 2026-10-16 的源码复核。目标是比较实际执行机制，而不是按功能名称打勾。项目基线沿用[来源清单](../sources/manifest.json)，保证能与此前研究互相复核；新增历史研究也只沿固定 HEAD 的祖先追溯。以下不构成 Solaris 的需求、设计或选型建议。

## 1. 统一研究单位：一次执行怎样成为可恢复的事实

应沿这条链阅读各项目，而不是把目录树当作完整架构：

```text
外部输入 / 内部任务消息
  → 接纳与排队（谁允许开始，忙时如何处理）
  → 控制状态（角色、行为、计划、任务及其所有权）
  → 上下文投影（哪些事实进入模型、顺序与预算）
  → 模型请求（快照、stream、取消、重试）
  → 工具调用（资格、授权、审批、实际执行隔离）
  → 工具结果闭合 / 子任务等待或通知
  → 安全边界上的状态变更与持久提交
  → 下一步、完成、恢复或中止
```

这是一张比较用的阅读地图，不声称三个项目拥有同名类或相同的状态机。压缩、后台模型调用、人工审批、子任务结果会在不同边界进入这条链，正是比较的重点。

| 研究环节 | Grow | Pi Durable | DeepSeek Harness |
|---|---|---|---|
| 主循环、控制分层、辅助模型调用 | [运行控制、Behavior / Role 与 Sideband](../research/grow/control-and-sideband.md) | [运行时、持久任务与控制通道](../research/pi-durable/runtime-and-channels.md) | [贯穿运行时的系统分析](../research/deepseek-harness/runtime-mechanisms.md) |
| token 计量、上下文投影、压缩 | [上下文与异步压缩](../research/grow/context-and-compaction.md) | [异步压缩完整协议](../research/pi-durable/context-and-compaction.md) | [现态运行链](../research/deepseek-harness/runtime-mechanisms.md)与[压缩历史](../research/deepseek-harness/context-and-compaction.md) |
| 权限、子任务、消息与 ACP | [权限与通信通道](../research/grow/authority-and-channels.md) | [运行机制中的工具边界与控制通道](../research/pi-durable/runtime-and-channels.md) | [运行机制](../research/deepseek-harness/runtime-mechanisms.md)、[权限/Subagent](../research/deepseek-harness/authority-and-subagents.md)、[审批/沙箱](../research/deepseek-harness/approval-and-sandbox.md) |
| 插件及依赖生命周期 | [代码组织](software-engineering/grow.md) | [代码组织](software-engineering/pi.md) | [Cordis 接入历史](../research/deepseek-harness/cordis-lifecycle-and-reload.md) |

独立 [Cordis](../research/cordis/README.md) 是插件运行时，不应为了填满表格而给它虚构模型压缩、Agent 权限或 ACP 实现。它的 service、Fiber、effect、isolate 提供依赖与生命周期语义；具体 Agent 的任务、会话和授权属于消费者应用。

## 2. “异步压缩”至少要拆成三个问题

1. **函数是否异步**：等待模型网络请求时是否释放线程/事件循环。
2. **前台是否并行继续**：摘要生成期间，主 Agent 是否还能推进推理或工具调用。
3. **压缩工作是否持久化**：进程退出后，选择的范围、阶段、重试时点和待提交结果是否仍有明确恢复协议。

只有第一项成立，不能称为后台并行压缩。只有第二项成立，也不能推导第三项。三者必须分别检查调用者是否 `await`、任务 owner、持久 checkpoint 和提交路径。

Grow 与 Pi Durable 都有真正与前台重叠的压缩路径，但二者提交条件不同。DSH 当前自动 pre-step 与 overflow 恢复路径会 `await` 压缩完成后再继续；不能因 TypeScript 的 `async` 关键字而列入同一种后台机制。来源：[compaction-basic/src/index.ts:158–176](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L158-L176)、[193–205](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/compaction/compaction-basic/src/index.ts#L193-L205)。完整调用链与手动维护准入见各自专题。

## 3. 两套异步压缩的核心差异：完成不等于采用

### 3.1 Grow：重新核对被压缩范围及控制语境

Grow 的 `background_compaction_source_is_current` 在发布前重新物化 Timeline，检查：

- active control context 的 Surface IDs 是否仍一致；
- 模型标识、API backend、context window 三元组是否一致；
- 原目标范围的 Surface IDs 是否仍满足范围有效性检查。

下面是实际实现的判断式，`authority` 在这里特指 active control contexts 的身份，不等于“所有权限规则的哈希”：

```rust
        Ok(authority == pending.authority
            && model_key.as_ref() == Some(&pending.model_key)
            && compaction_range_is_current(&materialized.surface_ids, &pending.target))
```

来源：[compaction.rs:2157–2189](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/compaction.rs#L2157-L2189)。

它解决的具体问题是：摘要基于旧范围生成，但主循环继续推进，控制事实或模型配置也可能变化。结果返回后必须决定“这份摘要是否还适用于当前上下文”。这里不能只检查 worker 已完成。范围替换、新增 tail 保留、Step 边界、取消与持久化 ACK 的完整链路见 [Grow 压缩专题](../research/grow/context-and-compaction.md)。

### 3.2 Pi Durable：固定摘要读取点，再通过 submission 改变 active head

Pi 的 `SummaryRequest` 保存 `tail`、`firstKept`、model、thinkingLevel、streamOptions 和 attempt；`select → summarize → retry` 阶段写入 task checkpoint。`summarize` 从 `{ at: tail }` 的历史视图重建当时输入。来源：[compaction.ts:40–60](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L40-L60)、[128–173](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L128-L173)。

conversation-owned 压缩不直接向忙碌会话 append，而是提交 `type: "write"`，使用 `compaction:<taskId>` 作为 requestId；generation-owned 阻塞压缩由持有 run 的 generation 等待，允许直接 append。来源：[compaction.ts:411–446](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts#L411-L446)。

stale 判定的实际范围很窄：

```typescript
export function isStale(boundary: Boundary, entry: EntryDraft): boolean {
	return typeof entry.head === "number" && boundary.head !== undefined && entry.head < boundary.head;
}
```

来源：[inbox.ts:145–147](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/inbox.ts#L145-L147)。它防止比当前边界更早的 head 回退，不等于 Grow 的控制身份、模型配置及范围联合复核；同 head 不因这个条件被拒绝。

### 3.3 一个具体竞态揭示两者不能笼统叫“安全异步压缩”

Pi 的真实测试 `loses an application edit placed while a compaction summarizes` 给出如下时序：

```text
旧输入 u1
  → compact 固定快照并开始等待摘要
  → 应用写入 edit，将 u1 替换为 REDACTED
  → 摘要完成并提交
  → active context 不再包含 REDACTED
```

测试直接断言的是：摘要请求仍包含旧 `u1`，最终上下文没有 `REDACTED`。这支持“并发 edit 不自动使旧快照摘要失效”的结论；测试使用 mock summary，**没有证明真实模型一定逐字泄露旧内容**。基于旧输入生成摘要可能带回应被修改的信息，是由此推导的应用风险。来源：[harness-compaction.test.ts:1861–1876](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/harness-compaction.test.ts#L1861-L1876)。

也不能反过来仅凭 Grow 的更多校验字段，就宣称 Grow 在一切编辑、权限变化、恢复场景下都不会发生类似问题。必须逐项追踪这些变化是否改变被校验的身份、触发取消，或由底层提交保护覆盖。

### 3.4 进一步对照：预算、升级、信息损失与恢复

| 环节 | Grow | Pi Durable |
|---|---|---|
| 默认触发 | 硬阈值默认窗口 80%，提前 10 个百分点；`>=` 触发 | blocking=`window−16384`，background 再提前 32768；严格 `>` |
| 原文保留 | 目标窗口 16%，至少 5000 估算 token 的合法摘要来源；遵守 prompt/工具响应组边界 | 目标 20000 估算 token；按 entry contribution 与工具配对选择 cut |
| 到达硬阈值 | 可提升并等待原后台 worker，不另发一份同任务摘要；原 deadline 不重置 | 可以另建 generation-owned blocking compaction；不必提升/等待原 conversation-owned task |
| 摘要源的有损环节 | model-free pre-prune 可先裁工具正文；之后摘要选区收缩保护完整可用工具证据 | 摘要序列化省略 thinking/system/image，工具结果文本截前 2000 字符 |
| 截断输出 | 非退化的 length/max-token 摘要可被接受，记录 truncated；不证明语义完整 | 只接受 stop、无 tool call、非空 text；length 不当成功摘要 |
| 后台完成 | Sideband 结果、主范围 replacement、Completed、UI 通知是不同点 | task completed 可只得到 submissionId，write 尚未 placed |
| 普通停止 | Stop 等路径会取消后台压缩，已提交事实不能被倒退成未发生 | 普通 conversation abort 跳过 background；手动 compact 不带 background 标记，会被普通取消触达 |
| 进程重启 | 恢复账本；未发布的 open compaction 结算为 interrupted/Failed，不续跑原 Rust Future | 从 select/summarize/retry checkpoint 恢复；未提交的摘要调用可能重发 |

这里的默认值不是对线上有效配置的调查；两边都可覆盖设置。详细公式、调用链、测试和各项例外见 [Grow 压缩专题](../research/grow/context-and-compaction.md)与 [Pi 压缩专题](../research/pi-durable/context-and-compaction.md)。

**可借鉴的机制及代价（分析归纳）**：Grow 的目标范围身份与控制语境复核，能保留无关 append 而拒绝已失效的摘要，但需要维护精确范围身份和取消路径；Pi 的持久化阶段把压缩纳入通用任务恢复，但需面对模型请求可能重发、并发 edit 与摘要冲突的应用语义；DSH 的 awaited 压缩与 maintenance 准入缩小同 Agent 前台推进造成的竞态面，代价是当前请求等待摘要。没有哪一项能单独推出摘要无损或端到端 exactly-once。

## 4. 权限应沿四个边界对照

| 边界 | 要观察的真实行为 | 常见错误推断 |
|---|---|---|
| 能力选择 | 哪些工具/扩展出现在请求中；谁能改变选择 | “模型看不到工具”就是完整安全隔离 |
| 执行准入 | 请求到达工具 handler 前的角色、模式、capability 或 policy 判断 | prompt 中的禁止语句等于执行拒绝 |
| 用户审批 | 请求身份、参数绑定、一次性/持久 grant、子任务路由、取消与超时 | 用户批准一次就是对任意后续操作授权 |
| 执行隔离 | 文件、进程、网络、外部宿主 API 的实际限制 | `sandbox`、`isolate` 或 `Role` 的名字自动证明隔离 |

这四层是研究用分类，不能把一个项目的对象名套给另一个。Grow 的权限链、child ceiling 与 permit；DSH 的 approval/sandbox/provider 分支；Pi 的 tools/callers/hooks/env 边界，分别在专题中按真实调用点说明。

| 实际问题 | Grow | Pi Durable | DeepSeek Harness |
|---|---|---|---|
| Role / Behavior 放在哪 | Role 与 Behavior 分开；后者不选择 Role 或授工具，且不同 Control 层有不同生效边界 | AgentDoc/选定 extensions/tools、ToolControl 与应用 Doc；不虚构同名 Behavior 控制器 | persona/preset/hooks、delegation lineage、可选 Team role；没有统一 Role→Behavior 类 |
| 子任务获得什么权限 | 继承/相交的 delegation ceiling 与独立模式、精确调用 permit；一次批准不扩大 ceiling | 官方示例复制配置并移除递归 subagent 工具；ownership 是生命周期关系，不是 subtree ACL | 本地 provider 捕获父策略快照；若已组合 approval 服务，子策略固定 never，但不等于已有能力只读；外部 provider 另查 |
| 可信扩展处于何处 | 插件配置、MCP/工具执行与宿主接线分别核查；prompt 不是授权主体 | 扩展是 trusted host code，未选 guard 不运行；无全 registry 不可绕过的安全 guard | Cordis 插件是 trusted host code；scope/service 可见性本身不是 OS 安全隔离 |

源码依据分别集中在 [Grow 控制分层](../research/grow/control-and-sideband.md)、[Grow 权限链](../research/grow/authority-and-channels.md)、[Pi 权限与状态归属](../research/pi-durable/runtime-and-channels.md)、[DSH 现态运行链](../research/deepseek-harness/runtime-mechanisms.md)。这里比较的是可证实的边界，不能因类名更完整就推断整体安全更强。

## 5. ACP 与 Agent 内部通信必须分开画

研究通信机制时，至少记录这六项：**谁发给谁、载荷类型、请求关联 ID、到达与被采用的区别、是否持久化、取消后迟到消息如何处理**。

应区分：

- **客户端/宿主 ↔ Agent 协议**：例如 ACP 的 session、prompt、notification、permission 交互。
- **主 Agent ↔ 子任务控制**：spawn、wait、stop、resume、结果回收与 owner 传播。
- **Agent ↔ Agent 内容消息**：询问、反馈、介入或结果投递，通常还要决定何时进入模型上下文。
- **辅助模型调用**：摘要、分类或结构化判断。它是否构成独立 Agent，要看是否拥有工具循环、权限与任务控制，而不能只看调用了另一个模型。
- **UI 事件投影**：已显示不一定已成为会话事实；执行事件和界面消息不能互相替代。

Grow 的 Sideband、内部 coordinator/SessionCommand 与 ACP 应分别解释；Pi 的 conversation submissions、task ownership 与工具自定义子任务组合应分别解释；DSH 的内部子会话与外部 provider（含 ACP）不能用一个“subagent 支持”标签掩盖权限和终止语义差异。

## 6. 如何判断一个章节是否真的讲透

本轮专题用以下问题自检；未覆盖的项明确留在各篇边界说明，不能把这张清单当作已经全部证明：

1. 实际入口、owner、数据结构和调用者是谁？
2. 哪些是持久事实，哪些只是运行时 handle、缓存或 UI 投影？
3. 输入何时冻结，哪些状态允许继续变化？
4. 正常流程在哪个边界提交；取消、失败、超时分别在哪里发生？
5. 外部副作用与本地提交之间有没有不确定窗口？
6. 子任务的权限、取消、预算、恢复和结果接纳是否分别定义？
7. 测试断言究竟验证了什么，哪些保证只是设计意图？
8. 关键提交修改了什么，后续是否覆盖或回退？

本轮是源码、历史 diff 与测试断言的静态研究，没有运行上游测试、真实模型请求、跨平台沙箱实验或性能基准。文档中的机制、取舍与可借鉴点不代表 Solaris 已选择它们。
