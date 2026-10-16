# Grow 深度补充：授权、Agent/Task、通信与 ACP

研究快照：`LordCasser/grow@0a0dd07cd3aa35d39365ae971df8f9b316185c9d`。本报告只读源码、规范、测试及 Git 历史；没有安装、编译或执行上游程序。下文“事实”指可从该 SHA 实现确认的行为，“测试证据”指已检查测试代码，**不表示本次运行通过**；“推断/未验证”单列。OpenSpec 是仓库当前契约入口，但判断实际保证仍追到执行调用点，不把规范的 SHALL 当运行证明。

## 1. 首先区分五条边界

1. **Agent definition/harness**：角色、提示、工具 authored eligibility、MCP inheritance 等定义；不是一个独立操作系统安全主体。
2. **SessionActor / Task 子会话**：每个 child 有 session identity、自己的 actor、模型上下文、临时授权与 owner；共用进程及部分基础设施。Task 可以要求 worktree，但 worktree 不等于进程沙箱。
3. **模型工具授权**：冻结 typed arguments → access projection → hard eligibility → Permission Gate → one-shot permit → 实际工具 adapter。工具“出现在目录中”不等于可执行。
4. **ACP**：客户端/宿主与 Grow Agent 的双向协议；包含宿主审批、文件、终端和 Session UI。不能将它称为 Grow 子代理之间的协议。
5. **内部通信和本地 peer 协议**：父子 coordinator/SessionCommand、持久 notification inbox、sideband 问答；跨 Grow 进程另有私有 IPC v2。它们可以通过 ACP 暴露操作入口，但不是同一个协议。

源码锚点：[`crates/codegen/shell/src/session/subagent_capability.rs:63–82`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L63-L82)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:1–76`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L1-L76)；[`crates/codegen/acp-transport/src/protocol.rs:1–22`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/protocol.rs#L1-L22)；[`crates/codegen/shell/src/coordination/protocol.rs:1–68`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/protocol.rs#L1-L68)。

## 2. 策略来源、优先级和完整授权链

### 2.1 来源不是简单“最后一个覆盖前一个”

权限规则 canonical loader 从 `$GROW_HOME/config.toml` 读取；只有 folder trust 通过，才加载 `find_project_configs(cwd)` 找到的项目配置。compact `[permission] deny/allow/ask` 是字符串数组；若存在 compact 字段，走 compact parser；坏条目警告并跳过。loader 返回 rules 集合与 provenance，默认 `PromptPolicy::Ask`，不是把 TOML `prompt_policy` 直接设成当前 permission mode。`spawn.rs` 再把 CLI permission rules 前置到集合。**实际匹配是顺序无关的 deny > ask > allow**，因此“CLI 排前面”不能覆盖配置 deny。

[`crates/codegen/workspace/src/permission/resolution.rs:16–139`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/resolution.rs#L16-L139)；[`crates/codegen/workspace/src/permission/resolution.rs:158–199`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/resolution.rs#L158-L199)；[`crates/codegen/shell/src/session/actor/spawn.rs:896–947`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/spawn.rs#L896-L947)；[`crates/codegen/workspace/src/permission/policy.rs:217–280`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/policy.rs#L217-L280)。

另有两种独立配置/状态，不能混写为上述来源优先级：
- session permission mode：Ask / Auto / AlwaysApprove；child 请求显式携带 request-local mode，缺省 child 规范成 Auto，而 primary 无 override 时使用 live primary mode。
- remembered state：Bash prefixes、MCP tool/server、web domains、edit policy 等；是运行期 approval 结果，不是 authored eligibility，也不能覆盖 deny。
- sandbox profile：独立的全局与项目 sandbox.toml；项目只能增加 profile 名称，不能替换全局已有名称。sandbox profile 和权限 Gate 分属不同层。

[`crates/codegen/workspace/src/permission/manager.rs:1198–1225`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1198-L1225)；[`crates/codegen/workspace/src/permission/state.rs:10–43`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/state.rs#L10-L43)；[`crates/codegen/sandbox/src/profiles.rs:117–185`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sandbox/src/profiles.rs#L117-L185)。

### 2.2 一次模型工具调用的实际次序

A. `preparation` 解析工具、取 live descriptor 最大权限；`project_call_access` 对**冻结参数**投影 required_access；超过 descriptor ceiling 立即返回工具未执行。

B. child 先看 exact native wire identity 或 exact MCP target 是否 hard eligible。不 eligible 的调用不能打开 approval 请求；返回要求通过 ask_parent 报告依赖，让父处理/重分配。eligible 再算是否在 immutable initial RWX 内且无需 descriptor-owned review。

C. preflight 还检查行为/对象约束，例如 Workflow Definition 只能在对应 behavior 下编辑、已保存 Definition 不允许直接覆盖、Run snapshots 不可改；这些并非一张“allow 工具”表可以绕过的检查。

C2. 在 Permission Gate 之前还有 PreToolUse Hook occurrence：保存 GateKind::Tool 的 hook lifecycle，持久化失败返回 internal_error，HookDecision::Deny 直接 deny_tool，不因后续 AlwaysApprove 放行。Hook payload 可以截断且带 truncated 标记，这与不得截断后允许的 classifier detail 是两个不同协议。[`crates/codegen/shell/src/session/actor/tool/preparation.rs:675–716`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/preparation.rs#L675-L716)。

D. AccessKind 交给 PermissionHandle；actor 收到请求即冻结 mode、cwd、scope snapshot、call evidence。GatePreflight 同时计算 direct policy、链式 Bash command gate、shell file-access gate。deny 最先返回 PolicyDeny。

E. 对 child，已在初始 RWX 内的调用可 fast-path，但 managed Ask、危险 shell floor、protected edit、需要用户交互的动作仍阻断该 fast-path。descriptor Required review 会让 whole-file write 每次走 Gate，而 matching edit 可保持既有路径。

F. Gate 继续处理 AlwaysApprove、session remembered grants、policy allow、Auto classifier、sandbox Bash auto allow/safe command/allowlist、最后 host prompt。具体条件不可简化为“一律自动模式覆盖 everything”。

G. 获准后签发 `ToolCallPermit`；dispatch 在执行前消耗并验证 permit，再调用冻结目标。任何失败返回 stale_tool_permit，不执行工具。

[`crates/codegen/shell/src/session/actor/tool/preparation.rs:536–625`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/preparation.rs#L536-L625)；[`crates/codegen/shell/src/session/actor/tool/preparation.rs:1374–1446`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/preparation.rs#L1374-L1446)；[`crates/codegen/workspace/src/permission/manager.rs:1461–1543`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1461-L1543)；[`crates/codegen/workspace/src/permission/manager.rs:1755–1850`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1755-L1850)；[`crates/codegen/shell/src/session/actor/tool/dispatch.rs:11–121`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/dispatch.rs#L11-L121)。

**重要细节**：当前 manager 的 AlwaysApprove 条件是 `effective_always_approve && !shell_forced_prompt`。direct policy Ask 本身不进入这个条件；显式 deny 一定在它前面，而 Bash secondary gate Ask 会阻断它。Auto 及 child in-fence 对 managed Ask 更严格。因此本实现不能概括为“所有 Ask 都优先于 AlwaysApprove”。GatePreflight 顶部注释、policy.rs 某些“可 defer”注释也不应替代该执行分支。[`crates/codegen/workspace/src/permission/manager.rs:1767–1841`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1767-L1841)；[`crates/codegen/workspace/src/permission/gate_preflight.rs:42–79`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/gate_preflight.rs#L42-L79)。

### 2.3 RWX 是保守能力投影，不是命令自然语言分类

关键映射：read/search/task_output/ask_parent/ask_subagent → Read；search_replace/hashline → ReadWrite；write/初始 send_subagent_message → Write；receipt-bound reply → None；kill_task → None，但仍由 backend owner 校验；web_fetch → ReadWrite；Task 按请求 child capability 投影，缺省按 All。动态/MCP 默认不假定只读，使用 descriptor/config trust-domain max，无法得知时 All。

shell 只有解析成功、无 opaque shell、属于 known observational 集合、且无外发命令才投影 ReadExecute；未知可执行程序、解析失败、写入或 curl/git fetch 等外发均 All。ReadWrite 与 Execute 是不可比较分支，交集为 ReadOnly。

```rust
let Some(tree) = workspace::permission::bash_command_splitting::try_parse_shell(command) else {
    return tool_protocol::ToolAccess::All;
};
```

[`crates/codegen/shell/src/session/actor/tool/authorization.rs:51–175`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/authorization.rs#L51-L175)。

Bash policy 不仅检查命令首词：共享 parser 拆链式 segments，剥 timeout/env 等 wrapper，递归 literal `bash -c`、`env -S`（有深度预算）；secondary gates 只升级 Reject/Ask，不用局部 Allow 为整个 script 放行。未知脚本/无法绑定文件 operand 失败关闭到 Ask，而非直接交给模型猜。[`crates/codegen/workspace/src/permission/policy.rs:128–215`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/policy.rs#L128-L215)；[`crates/codegen/workspace/src/permission/gate_preflight.rs:1–79`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/gate_preflight.rs#L1-L79)。

## 3. 子代理权限的继承、削减与恢复

### 3.1 三个不同概念：可见、可申请、可直接执行

`visible_native` 是模型可见目录；`eligible_native` 是 exact identity + authored snapshot / trusted descriptor 过滤；`native_call_available` 还必须满足 initial RWX 且 review != Required。只读便利工具与少量 intrinsic control 可 eligible；None 并非任意 control 工具自动授权。`send_subagent_message` 注入到未 authored 的 read-only child 时仅保留 reply 的 None 能力。Task 到最大深度可保留 schema 可见，却移除 authored eligibility，真正 dispatch 拒绝，避免以隐藏 schema 充当安全边界。

[`crates/codegen/shell/src/session/subagent_capability.rs:84–159`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L84-L159)；[`crates/codegen/shell/src/session/subagent_capability.rs:240–267`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L240-L267)；[`crates/codegen/shell/src/agent/subagent/resolution/definition.rs:198–259`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/resolution/definition.rs#L198-L259)。

### 3.2 委派天花板不被一次批准扩大

child initial mode 先由 Task overrides > Agent definition > default 解析，再与直接 security parent 的 `DelegableCapabilityCeiling` 相交；这个步骤发生在 worktree、MCP 或 session 副作用之前。根请求授权的是本次 Task 要求的 child 能力；后代不能因为自己得到一次高权限 call permit，就把更高能力委派给下一代。

```rust
pub(crate) fn constrain_mode(
    &self,
    requested: tool_types::SubagentCapabilityMode,
) -> tool_types::SubagentCapabilityMode {
    requested.intersection(self.initial_mode)
}
```

[`crates/codegen/shell/src/session/subagent_capability.rs:29–59`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L29-L59)；[`crates/codegen/shell/src/agent/subagent/handle_request.rs:340–365`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/handle_request.rs#L340-L365)；[`crates/codegen/shell/src/agent/subagent/resolution/definition.rs:261–285`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/resolution/definition.rs#L261-L285)。

MCP ceiling 是 server → **client_id** 的 binding，不仅 server name；还与当前 Agent `McpInheritance` 相交，再核对 live eligibility 内是否仍包含该 tool/transport。绑定替换提升 authorization_epoch，服务重启/发现 generation 改变会刷新目录；旧 permit 因 epoch 或 transport generation/client_id/max_access 变化失效。

[`crates/codegen/shell/src/session/subagent_capability.rs:16–59`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L16-L59)；[`crates/codegen/shell/src/session/subagent_capability.rs:269–325`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L269-L325)；[`crates/codegen/shell/src/agent/subagent/handle_request.rs:1207–1234`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/handle_request.rs#L1207-L1234)。

角色切换可以替换 authored tools/catalog，但不改变 child birth RWX；每次 rebuild 重套 max-depth、Goal lifecycle 禁止、parent scheduler 禁止；Workflow-owned child 还禁止另启 Workflow。resume 继承 canonical transcript/model，却重新构建 system prompt、live grants、tool runtime，不能把旧 grant/permit 从轨迹复制出来。[`crates/codegen/shell/src/session/subagent_capability.rs:185–211`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L185-L211)；[`crates/codegen/shell/src/agent/subagent/resolution/definition.rs:228–259`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/resolution/definition.rs#L228-L259)；[`crates/codegen/tools/src/implementations/grow_build/task/types.rs:89–132`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/types.rs#L89-L132)。

### 3.3 精确调用批准绑定什么

permit 包含 call_id、tool_name、dispatch_target_name、required_access、descriptor max、canonical arguments hash、cwd、actor source、child epoch、MCP binding；原子 consumed 位只允许一次。

```rust
prepared.permit.consumed
    .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
    .map_err(|_| stale("the one-shot permit was already consumed"))?;
```

注意这是源码真实三行的排版折叠；完整实现锚点见下。它**先消费再检查**其余字段，因此 stale permit 也不能再次利用。whole-file write review evidence 使用 actual tool identity、目标路径、内容 byte length、digest、有界 preview 和 canonical hash，避免把 write 误认成 search_replace，或者把截断内容冒充全文已审阅。[`crates/codegen/shell/src/session/actor/tool/dispatch.rs:38–121`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/dispatch.rs#L38-L121)；[`crates/codegen/shell/src/session/actor/tool/authorization.rs:177–350`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/authorization.rs#L177-L350)。

## 4. 审批通道、关联、并发和持久化

### 4.1 请求/响应关联

PermissionHandle 把 AccessKind、ToolCallUpdate、EditPathContext、PermissionRequestContext 及 oneshot respond_to 发给 manager。host prompt 发 ACP RequestPermissionRequest，带 **session_id + tool_call_update（tool_call_id）+ 此请求实际生成的 option IDs + metadata**。child 使用自己的 session_id，pager 将已注册 child 请求显示/排队到 primary，并通过原 responder 送回结果；未注册 child 被 Cancelled。响应 selected.option_id 只能在本次 options map 中解析，MCP scope/Bash scope metadata 再与当前 AccessKind 核验，不能由响应声明另一个 tool/server 或不相关命令 prefix。

[`crates/codegen/workspace/src/permission/manager.rs:1145–1194`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1145-L1194)；[`crates/codegen/workspace/src/permission/prompter.rs:704–750`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/prompter.rs#L704-L750)；[`crates/codegen/workspace/src/permission/prompter.rs:771–897`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/prompter.rs#L771-L897)；[`crates/codegen/pager/src/app/acp_handler/tests/subagent_permission_routing_tests.rs:27–112`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/pager/src/app/acp_handler/tests/subagent_permission_routing_tests.rs#L27-L112)。

timeout、transport error、Cancelled 都不是 Allow；prompt timeout 由配置传入。等待期间 requester closed、scope reset/release、shutdown 通过 cancellation 生效，await 后再次核验，避免同一 tick 中 scan/classifier/prompt 先返回 Allow 而 revoke 已发生。child Auto 使用 parent-context judgment，但这是 Gate 的判断输入，既不更新 child immutable authority，也不是 ask_parent 文本回话授予文件权限。Auto classifier 输入超过完整 detail budget 即 Unavailable：MCP 1024 bytes、其他 2048 bytes（[`crates/codegen/workspace/src/permission/auto_mode.rs:1294–1297`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/auto_mode.rs#L1294-L1297)）；不能截断后作允许判断；child Unavailable/Block 返回本次非终止拒绝，不是自动扩大权限。

[`crates/codegen/workspace/src/permission/manager.rs:1660–1735`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1660-L1735)；[`crates/codegen/workspace/src/permission/manager.rs:1850–2130`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1850-L2130)；[`crates/codegen/workspace/src/permission/manager.rs:2565–2658`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L2565-L2658)。

### 4.2 manager 是并发处理请求、串行提交 scope 的 actor

- mailbox 本身 unbounded，但 request admission 在 enqueue 前以 guard 限制：child 共享上限 64，root 可以用总上限 72，保留 primary 余量；超限 PolicyDeny，不会无限堵住控制消息。
- 每请求 JoinSet spawn_local；慢 child classifier 不阻止 primary read、reset/release；scope 用 Rc<RefCell>，同步 commit 合并 mutation 到当前 scope，避免 snapshot 全量写回丢失另一个同时批准的 grant。
- ResetState 撤销 root/children 所有旧 token，清空 child scopes；ReleaseChild 只撤销该 child；primary mode change invalidate root scope。remembered Bash deny 也 invalidate 老请求，防止旧 Allow 回流。
- 成功发送 decision 才应用 mutation；接收方已消失则不保存允许。persist 失败仅记录 warning：**本次 Allow 可已生效，但下次启动未必记住**，不能宣称落盘与执行同一事务。
- audit sequence 是 process-local fence，保证 async audit bridge 与 turn terminal 的顺序；raw access detail/model classifier prose 不进入 durable PermissionEvent。queue_depth 是当前 inflight，不是 UI 等待人数；wait_ms 从 dequeue 起，不含 mailbox 前排队。

[`crates/codegen/workspace/src/permission/manager.rs:198–235`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L198-L235)；[`crates/codegen/workspace/src/permission/manager.rs:1145–1194`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1145-L1194)；[`crates/codegen/workspace/src/permission/manager.rs:2590–2658`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L2590-L2658)；[`crates/codegen/workspace/src/permission/manager.rs:2724–2848`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L2724-L2848)；[`crates/codegen/workspace/src/permission/types.rs:7–99`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/types.rs#L7-L99)。

### 4.3 真正保存什么、保存多久的范围

root load disk，child 以 session_id 独立建立 default PermissionState，**不从 parent/sibling 拷贝 grants**。child mutation 仅内存，ReleaseChild/重启后消失；allow edits for session 也不是持久授权。root remembered mutation（启用 remember_tool_approvals 时可提供相关选项）写入 cwd 对应 sessions directory；有 client identifier 用 exact UTF-8 SHA-256 文件名，无 identifier 用 permission.toml。client-specific 文件只有 NotFound 才 fallback shared；invalid UTF-8、目录、FIFO、过大文件等读失败不导入 shared grants。合法 UTF-8 但 TOML/schema 不合法是另一分支，会尝试重置 default 文件。

读写限 1 MiB，Unix 非阻塞打开并核验已打开 handle 的 ordinary-file metadata，实际读取 limit+1；write atomic publish，单 manager persistence mutex 序列化。**推断**：这里没有证明多个独立 manager 对同一路径跨进程 merge，atomic replace 只避免半文件，不证明同时缓存修改无 last-writer loss。

[`crates/codegen/workspace/src/permission/state.rs:10–184`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/state.rs#L10-L184)；[`crates/codegen/workspace/src/permission/manager.rs:1447–1457`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L1447-L1457)；[`crates/codegen/workspace/src/permission/manager.rs:2730–2733`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L2730-L2733)；[`crates/codegen/workspace/src/permission/manager.rs:2813–2826`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager.rs#L2813-L2826)。

## 5. 实际执行与隔离边界

### 5.1 FS / shell adapter 会改变执行发生在哪台机器

Session spawn 检查 client_fs_capable + gateway：满足则 `AcpFsAdapter`，否则 LocalFs。ACP adapter 向 host 反向请求 read_text_file / write_text_file；文本需 UTF-8；delete 返回 unsupported；ACP 没有 conditional write/create-if-absent。因此“Grow 进程沙箱覆盖所有工具文件操作”不成立：host 执行受 host 自己约束，需分开审计。AcpSessionFs 的 display_cwd rewrite 防错误写入 overlay 外的显示路径，不是根目录 confinement：不在 display prefix 的路径原样通过。

[`crates/codegen/shell/src/session/actor/spawn.rs:1221–1230`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/spawn.rs#L1221-L1230)；[`crates/codegen/workspace/src/file_system/adapter.rs:1–90`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/file_system/adapter.rs#L1-L90)；[`crates/codegen/workspace/src/file_system/acp_fs.rs:39–53`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/file_system/acp_fs.rs#L39-L53)。

AcpTerminalRunner 以 session_id 创建 host terminal，带 command、env、cwd、output limit；随后 wait exit，timeout 时 kill，再 output/release。错误分支/kill-release best effort 不可宣传为远端进程必定终止。local streaming terminal 的 known Linux launch 在 pre_exec 安装 child network filter；ACP host terminal 不会因为 Grow 本地 seccomp 自动继承隔离。

[`crates/codegen/shell/src/terminal/acp_terminal.rs:11–118`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/terminal/acp_terminal.rs#L11-L118)；[`crates/codegen/shell/src/terminal/streaming_local_terminal.rs:896–932`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/terminal/streaming_local_terminal.rs#L896-L932)。

### 5.2 OS sandbox 是启动时不可逆的进程边界

SandboxManager 使用 enforce feature 下 nono/Landlock/Seatbelt；作用于 Grow 进程内 fs 和继承子进程。process-level 网络留给 LLM API，不意味着整个进程断网；child 网络单独处理。profile 为 workspace/devbox/read-only/strict/off/custom；requested profile、is_active/applied 是不同状态。

必须同时看库与启动层：`SandboxManager::apply` 遇不支持/失败可能 warn 并 Ok 返回；但 shell 启动代码对需要 protection 的 custom/hook-write-deny profile 在 Linux/macOS 再核验，未建立保护则 exit(1)。Linux required bwrap 缺失、exec 失败或伪造 marker 无真实 hook mounts 也拒绝启动。不能一概说“fail-open”，也不能一概说“所有平台 fail-closed”：非 enforce、非支持平台、Off/Devbox 的条件不同，本次没有运行矩阵。

[`crates/codegen/sandbox/src/lib.rs:8–17`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sandbox/src/lib.rs#L8-L17)；[`crates/codegen/sandbox/src/lib.rs:170–235`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sandbox/src/lib.rs#L170-L235)；[`crates/codegen/shell/src/config/mod.rs:565–646`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/config/mod.rs#L565-L646)。

Linux known child launches 的 seccomp 禁 connect/bind/sendto/sendmsg/sendmmsg/listen/accept、io_uring 三入口；先验证 architecture，x86_64 拒绝 x32 marker。为防继承的已连接 socket 通过 write 外发，exec 前将 stderr 以上 fd 标 CLOEXEC，仅显式 Grow-owned shell state pipes 可例外；建立边界失败则 spawn 失败。实现先 close_range(3, UINT_MAX, CLOSE_RANGE_CLOEXEC)，再仅清除获准 fd 3/4 的 CLOEXEC，失败直接返回 Err（[`crates/codegen/sandbox/src/child_net.rs:253–320`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sandbox/src/child_net.rs#L253-L320)）。它是 Linux known launch paths 的保证，不能扩展为 macOS/Windows 等价网络隔离，更不是 URL allowlist。[`crates/codegen/sandbox/src/child_net.rs:3–115`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/sandbox/src/child_net.rs#L3-L115)；[`openspec/specs/sandbox-boundary/spec.md:30–43`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/specs/sandbox-boundary/spec.md#L30-L43)。

### 5.3 worktree 与共享文件竞态

`isolation=worktree` 会计划 child worktree 路径，先持久化 parent spawn intent，再创建/rehydrate；resume 缺 worktree 且无 snapshot 失败。None 模式 child cwd 限制在 parent workspace 范围内；独立 worktree 提供工作副本隔离，**源码未给出每 child 单独 mount/process/security principal**。因此同进程、相同凭据、允许绝对路径的工具仍依赖 Gate/OS sandbox，而不是 worktree 名称。

[`crates/codegen/shell/src/agent/subagent/handle_request.rs:431–535`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/handle_request.rs#L431-L535)；[`crates/codegen/shell/src/agent/subagent/handle_request.rs:922–1001`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/handle_request.rs#L922-L1001)。

现有文件 search_replace 要求 adapter conditional write；本地 adapter 对 cooperating writers 锁定并 compare source bytes，拒绝 mismatch/replaced target；create 要 confirmed NotFound + exclusive create，不把 PermissionDenied 当不存在。契约明确 advisory-lock 不覆盖不合作外部 writer，ACP adapter 不支持条件写时失败，而非退回 unconditional。本次进一步核对 LocalFs：最多等待 5 秒 advisory exclusive lock，检查 opened handle/path 的 inode identity、长度与每块 expected bytes，随后通过已锁 descriptor seek/write/set_len，最终再次检查 path identity。创建先同目录 tempfile 写入并 sync，再 persist_noclobber。注意既有文件更新是原地写，发生 IO 失败或进程崩溃仍可能留下部分内容；此实现没有 copy-on-write/rollback 事务保证。[`crates/codegen/tools/src/computer/local/file_system.rs:103–159`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/computer/local/file_system.rs#L103-L159)；[`crates/codegen/tools/src/computer/local/file_system.rs:257–284`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/computer/local/file_system.rs#L257-L284)；[`crates/codegen/tools/src/implementations/grow_build/search_replace/mod.rs:255–337`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/search_replace/mod.rs#L255-L337)。[`openspec/specs/tool-authorization/spec.md:176–228`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/openspec/specs/tool-authorization/spec.md#L176-L228)。


### 5.4 URL 授权不是 child 网络过滤

web_fetch 的 domain matcher 仅规范化 host（大小写、www、尾点），path 保留大小写与末尾点，前缀必须以完整路径段边界匹配，避免 /docs 授权扩成 /docs-evil。HTTP client 禁自动 redirect；原始 URL 经 SSRF 检查，302 等只解析/验证 Location 并返回 RedirectRequired（original_url, redirect_url），包括同 host 换 path/port。目标必须下一次工具调用重新走 Gate。SSRF allow_local 来自工具参数策略，不能把 shell seccomp 的已启用状态当成此进程内 HTTP 请求的安全证明。本次未验证 DNS rebinding 全链路保证。

[`crates/codegen/tools/src/implementations/grow_build/web_fetch/domain.rs:52–145`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/web_fetch/domain.rs#L52-L145)；[`crates/codegen/tools/src/implementations/grow_build/web_fetch/http.rs:48–64`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/web_fetch/http.rs#L48-L64)；[`crates/codegen/tools/src/implementations/grow_build/web_fetch/client.rs:390–426`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/web_fetch/client.rs#L390-L426)。

搜索还有细粒度防漏：生效 Read/Grep/Any deny patterns 被注入 DenyReadGlobs，grep 在递归检索时转换排除项，防止只给根搜索路径授权却读出子目录被 deny 的文件；这不是 OS 强制 deny 的替代。[`crates/codegen/shell/src/session/actor/session_setup.rs:360–371`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/session_setup.rs#L360-L371)；[`crates/codegen/tools/src/implementations/grow_build/grep/mod.rs:1770–1822`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/grep/mod.rs#L1770-L1822)。

## 6. Task 生命周期、取消与结果交付

### 6.1 ownership 和唯一 writer

Task 的 SubagentRequest 含 UUIDv7 id（child session id）、parent_session_id、parent_prompt_id、subagent_type、prompt、runtime overrides、resume_from、cwd、run_in_background、surface_completion、await_to_completion、owner（Task/Goal revision/Workflow run）、cancel token。coordinator 持有所有 reply senders 与 pending/active/completed/finalizations；ChildRunner 只拿 plain request/data + reporter，不自行决定终态交付。

[`crates/codegen/tools/src/implementations/grow_build/task/types.rs:89–147`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/types.rs#L89-L147)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:1–76`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L1-L76)。

默认前台预算 45 秒，到期转后台 handoff，不是 kill；await_to_completion 不用这个 deadline。原调用方 drop 也不等于 child 没执行，owned run 可转后台继续。后台仍可 durable completion notification 回流；live blocking waiter 接收结果时会抑制重复 async surface，已超时/已 drop waiter 不应吞后续通知。completed cache 1024；pending + active + finalizations 总 admission 上限 64、待 finalization 输出内存预算 8 MiB，有 recovery backpressure。[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:370–390`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L370-L390)

[`crates/codegen/tools/src/implementations/grow_build/task/coordinator_state.rs:16–19`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator_state.rs#L16-L19)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator_state.rs:185–195`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator_state.rs#L185-L195)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs:930–1155`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs#L930-L1155)。

### 6.2 取消作用域与晚到 spawn

取消不只是 token：coordinator 记录 cancelled prompt scopes、spawn_blocked_sessions，以抵挡 Stop 与 detached late Task spawn 竞态；parent prompt cancel 只取消该 prompt children，避免误杀早先 prompt 背景工作；parent session cancel 范围更广，重新开放 admission 是单独命令。Goal cancel barrier 捕获该时刻确切 child IDs，后来的同 Goal 新 generation 不延长旧 barrier。Workflow ownership 另有 drain，不按普通 Task 全部混杀。

取消 wire outcome 明确区分 Cancelled、AlreadyFinished{status}、NotFound、Unauthorized。Cancelled 表示已接纳取消、真实 finished 仍待产生；不能把点击停止 UI 当持久终态。kill None access 只是 RWX 投影为空，backend 仍按 owner 校验。

[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:57–65`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L57-L65)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:98–104`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L98-L104)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:1224–1330`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L1224-L1330)；[`crates/codegen/shell/src/extensions/task.rs:52–103`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/extensions/task.rs#L52-L103)。

### 6.3 execution returned 不等于 terminal committed

runner 返回后，coordinator 看 terminal_committed。未成功持久化保留 finalization_pending，并保留原执行 outcome，而不是伪造 failed 或把未持久结果作为已完成发出。reconciliation 有每周期最多 3 尝试、cycle deadline，待显式新 admission 可开启新周期；panic 被捕获走补偿输出。output 读取用 bounded Send worker queue，不在 actor command handler 同步堵塞文件 IO。子 run 完成时 ActiveChildRegistration Drop 移除 ACP child control route，避免残留可操作目标。

[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:952–1169`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L952-L1169)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:1175–1222`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L1175-L1222)；[`crates/codegen/shell/src/agent/subagent/handle_request.rs:4–28`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/subagent/handle_request.rs#L4-L28)。

## 7. 消息、问答、steer、peer 是不同通道

### 7.1 父子问答：有上下文但无工具的 sideband

`ask_subagent` 只能到活跃 owned child，`ask_parent` 从活跃 child 到 direct parent；coordinator 查 immediate_parent_session_id，Workflow child 有额外禁用。请求不会把任意 target ID 当授权。目标 materialize frozen portable conversation，然后发一次 InfoRequest sideband，没有 tools、没有 tool_choice，不能承诺 follow-up。与主 turn surface 分开，仍记录 sideband 请求/结果与 usage。**这是一条获取意见的通道，不是 delegated execution，也不会授予 RWX。**

[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:734–780`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L734-L780)；[`crates/codegen/shell/src/session/actor/coordination.rs:115–139`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/coordination.rs#L115-L139)；[`crates/codegen/shell/src/session/actor/coordination.rs:240–290`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/coordination.rs#L240-L290)。

### 7.2 父到子指导与 receipt-bound 回复

初始 send 必须指定 owned active child；回复必须指定 reply_to，不许另选 target、不许 interrupt，检查源 session 的真实 received receipts。completed/cancelled child 只允许 receipt-only 路由核对过去交付，不能借重试开启新消息。

receiving actor 在 step_control_gate 下验证非空/≤16 KiB，查已有 receipt（同 identity 同 payload 可返回既有 receipt，冲突拒绝）；目标需 termination open，初始指导还要求活跃 foreground regular task steering_open。先 durable receive，再设 interrupt watch；不是先打断再尝试保存。notification payload content-addressed 与 Timeline receipt 分开保存，消费也有 durable gate。

[`crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:782–857`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs#L782-L857)；[`crates/codegen/shell/src/agent/mvp_agent/subagent_coordinator/interaction.rs:58–105`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/mvp_agent/subagent_coordinator/interaction.rs#L58-L105)；[`crates/codegen/shell/src/session/actor/notification_drain.rs:7–92`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/notification_drain.rs#L7-L92)；[`crates/codegen/shell/src/session/notification_inbox.rs:152–209`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/notification_inbox.rs#L152-L209)。

发送方等 ACK 最多 30 秒；ready durable ACK 在 simultaneous cancellation 中优先；失败后最多一次 250ms receipt read 核对，**不自动重发**。没有可证实 receipt 返回 Unconfirmed（target may have accepted），不是 Rejected，也不宣称 exactly-once network delivery。reply None access 的 authority 来自 runtime receipt 与 lineage，而不是模型提供的 reply_to 文本。

[`crates/codegen/shell/src/agent/mvp_agent/subagent_coordinator/interaction.rs:109–202`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/mvp_agent/subagent_coordinator/interaction.rs#L109-L202)；[`crates/codegen/shell/src/session/actor/tool/authorization.rs:123–133`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/authorization.rs#L123-L133)。

### 7.3 用户输入队列与 steer

ACP `grow/steer` 是用户侧输入通道，different from child messages。steer 携带 expected_turn_id、content 与 interjection identity；先持久 input admission/Hook，再在 step safe-point drain。代码在 slow Hook 前捕获 server-minted durable turn identity，防客户端 prompt ID 重用导致 ABA。无法消费的 accepted steer 可按原身份/精确 payload 重排，内部 synthetic input 与正式 user input 区分。`grow/queue/prompt_status` / `grow/queue/control` 可核对及控制队列；它们是 host extensions，不能等同 send_subagent_message。

[`crates/codegen/shell/src/session/actor/interjection.rs:14–119`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/interjection.rs#L14-L119)；[`crates/codegen/shell/src/agent/mvp_agent/acp_agent.rs:2082–2107`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/mvp_agent/acp_agent.rs#L2082-L2107)。

### 7.4 本地 peer IPC v2：真正跨 session/process 协作

manifest 有 peer UUID、pid、incarnation、endpoint、transport、token、heartbeat/expires、sessions；heartbeat 2 秒、lease 10 秒；Unix 私有目录/文件，Windows 走相应本地 transport。协议明确注明与 ACP stable v1 无关：ClientHello(version, peer_id, incarnation, bearer_token, source_session_id)，ServerHello accepted/error；Request = Ping/Describe/Ask/Cancel；Response = Pong/Description/Progress/Inquiry/Cancellation/Error。

```rust
// Grow's private IPC version, unrelated to ACP's stable v1 wire schema.
pub(crate) const PROTOCOL_VERSION: u32 = 2;
```

[`crates/codegen/shell/src/coordination/manifest.rs:10–60`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/manifest.rs#L10-L60)；[`crates/codegen/shell/src/coordination/manifest.rs:106–179`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/manifest.rs#L106-L179)；[`crates/codegen/shell/src/coordination/protocol.rs:6–68`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/protocol.rs#L6-L68)。

握手验 UUID/version、constant-time bearer token、source manifest 的 incarnation、有效 lease 与 source session 成员关系。Ask 用 (source peer_id, inquiry_id) 去重；同 ID 同 payload 订阅原 run，改 payload 拒绝。重连不能把请求重放给新 target incarnation。队列最多 32、问题 16KiB、approval 2 分钟、inquiry deadline 5 分钟、terminal memory cache 10 分钟；Timeline audit 用于重启恢复，不依赖 UI replay 文本。

同 canonical cwd peer inquiry 可不经跨 workspace prompt；不同 cwd 且非 delegation 必须 target 用户批准，且 receipt/approval/terminal 都先 durable。之后仍是 frozen no-tool 单次 sideband，而非允许对方操控会话。**推断**：这是同用户本机协调安全模型；token 存于私有本地 manifest，不是针对同 UID 恶意进程的强多租户隔离证明。

[`crates/codegen/shell/src/coordination/runtime.rs:1026–1117`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/runtime.rs#L1026-L1117)；[`crates/codegen/shell/src/coordination/inquiry.rs:12–16`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/inquiry.rs#L12-L16)；[`crates/codegen/shell/src/session/actor/coordination.rs:11–108`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/coordination.rs#L11-L108)；[`crates/codegen/shell/src/session/actor/coordination.rs:139–188`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/coordination.rs#L139-L188)。

## 8. ACP 端点、方法、数据与宿主交互

### 8.1 transport 与 SDK 层

`acp_transport::protocol` 重导出 SDK `schema::v1`，底层 SDK 为 2.x。Grow traits 可 !Send，因为 Session owner 在 LocalSet；SDK Send handler 经 channels 桥接，每 inbound request 由 spawned local future dispatch，responder 持有 JSON-RPC 对应响应与 request cancellation。进程内 gateway 自己用 typed AcpArgs<T> + oneshot，不手工把不同 request 的 response 混用。

入口至少包括 `grow agent stdio`（继承 pipes）、leader in-process adapter，以及 agent server 接线；in-process leader 用 8 MiB simplex byte streams，再按 newline JSON text 桥接。此处未将 server adapter 自动声称为公开 Internet endpoint，网络监听/部署 ACL 未在本次展开。

[`crates/codegen/acp-transport/src/handler.rs:7–14`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/handler.rs#L7-L14)；[`crates/codegen/acp-transport/src/connection.rs:16–121`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/connection.rs#L16-L121)；[`crates/codegen/acp-transport/src/message.rs:47–64`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/message.rs#L47-L64)；[`crates/codegen/acp-transport/src/channel.rs:33–59`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/channel.rs#L33-L59)；[`crates/codegen/shell/src/agent/app.rs:277–339`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/app.rs#L277-L339)；[`crates/codegen/shell/src/leader/in_process.rs:16–74`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/leader/in_process.rs#L16-L74)。

### 8.2 标准双向面

客户端 → Agent：initialize、authenticate、session/new、session/load、session/prompt、session/cancel(notification)、session/set_mode、session/set_config_option、session/list，以及 extension method/notification。`initialize` 返回 ProtocolVersion::V1，load_session/embedded_context/http+sse MCP capabilities；Grow `_meta` 广告 grow/hooks、grow/fs_notify、可用时 grow/coordination(version=2, localOnly=true)、SDK MCP reverse channel 等。

Agent → 客户端：session/request_permission、session/update、fs/read_text_file、fs/write_text_file、terminal/create/output/release/wait_for_exit/kill，以及 extensions。默认未实现方法可 method_not_found，不应将 trait 存在理解为任何 host 都支持。

[`crates/codegen/acp-transport/src/handler.rs:14–156`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/handler.rs#L14-L156)；[`crates/codegen/acp-transport/src/message.rs:136–192`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/message.rs#L136-L192)；[`crates/codegen/shell/src/agent/mvp_agent/acp_agent.rs:169–230`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/mvp_agent/acp_agent.rs#L169-L230)。

典型关键数据：
- PromptRequest 的 session_id 与 content blocks；PromptResponse/stop reason 是 prompt 生命周期输出，streaming 内容走 SessionNotification/SessionUpdate。
- ToolCallUpdate 以 tool_call_id 关联状态、title/kind、raw input、locations/content；Grow `_meta.grow/tool` 保留 canonical tool identity，`grow/tool_call` 增加 descriptor_max_access/required_access/permit trajectory。
- permission request 使用同 tool-call identity，而 response 是 Selected(option_id) 或 Cancelled；approval 不是向另一个 agent 发一段“yes”文本。
- TerminalCreate 带 session/cwd/env/outputByteLimit，返回 terminal_id 后以同 ID output/wait/kill/release。

[`crates/codegen/shell/src/session/actor/tool/preparation.rs:6–70`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/preparation.rs#L6-L70)；[`crates/codegen/workspace/src/permission/prompter.rs:704–742`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/prompter.rs#L704-L742)；[`crates/codegen/shell/src/terminal/acp_terminal.rs:26–112`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/terminal/acp_terminal.rs#L26-L112)。

### 8.3 Grow 扩展面（代表性实际路由）

- session：info/set_agent/close/list/updates/state/import/search/rename/delete/fork/update_mcp_servers。
- queue：prompt_status/control；输入：grow/steer、grow/btw、recap、prompt_history。
- task/subagent：grow/task/*、grow/subagent/*，包含 typed cancel DTO；scheduler 另一路由。
- peer coordination：grow/coordination/list/ask/get/cancel，将 host request 转到 private coordination runtime；外层 ACP 不改变内层协议身份。
- MCP/plugins/hooks：grow/mcp/*、grow/plugins/*、grow/hooks/*；SDK server 可以借 reverse `grow/mcp/sdk_call` 在 host 内运行。
- fs/terminal/git/worktree/search/code/memory 等工具性扩展；未知方法返回 method_not_found。

所有上述是 host-control API 可达面，不意味着全部走 model tool Permission Gate；必须分别追 extension handler/session owner 检查，不能把模型 Gate 当全部 ACP 方法的通用鉴权中间件。本报告对 cancel owner/peer handshake 追到底，对所有管理扩展完整 ACL **未验证**。

[`crates/codegen/shell/src/agent/mvp_agent/acp_agent.rs:2060–2194`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/agent/mvp_agent/acp_agent.rs#L2060-L2194)；[`crates/codegen/shell/src/extensions/task.rs:14–103`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/extensions/task.rs#L14-L103)。

### 8.4 cancellation 的协议层与业务层

ACP request cancellation 用 SDK `run_until_cancelled`。若被取消的是 PromptRequest，transport adapter 随后调用 `agent.cancel(session_id)`，把 RPC 取消映射到业务 cancel；普通 extension request 被取消不自动证明其已接纳副作用回滚。标准 CancelNotification 也直接 dispatch 到 handler；因此要区分请求 future 取消、输入 admission 事实、task cancelling 和 durable terminal。

[`crates/codegen/acp-transport/src/connection.rs:226–244`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/connection.rs#L226-L244)；[`crates/codegen/acp-transport/src/connection.rs:283–315`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/connection.rs#L283-L315)。

## 9. 可复核测试与历史证据

### 9.1 本次检查到的测试（未运行）

- permission concurrency：64/72 saturation 不堵 control、caller cancel 后 guard 生命周期、reset ACK 等待存储且报告失败、并发 remembered grants merge、最新 denial counters、reset/release/mode-change 丢弃迟到 allow、child classifier 不堵 primary local read、child grants 不流向 sibling/root。[`crates/codegen/workspace/src/permission/manager/concurrency_tests.rs:166–305`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager/concurrency_tests.rs#L166-L305)；[`crates/codegen/workspace/src/permission/manager/concurrency_tests.rs:363–566`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager/concurrency_tests.rs#L363-L566)；[`crates/codegen/workspace/src/permission/manager/concurrency_tests.rs:660–887`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/workspace/src/permission/manager/concurrency_tests.rs#L660-L887)。
- permit：one-shot、arguments/cwd/actor mutation、child epoch invalidation。[`crates/codegen/shell/src/session/actor/tool/dispatch.rs:181–254`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/actor/tool/dispatch.rs#L181-L254)。
- capability：delegation intersection、MCP exact identity、RW 与 RX incomparable、descriptor review never fast path、receipt-only reply、parent coordination does not approve forbidden tool。[`crates/codegen/shell/src/session/subagent_capability.rs:441–660`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/session/subagent_capability.rs#L441-L660)。
- coordinator：uncommitted success stays finalization_pending、cache eviction 不能遗失 pending finalization、recovery capacity backpressure、caller drop/foreground timeout、duplicate ID、late spawn after cancel、scoped teardown。[`crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs:494–660`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs#L494-L660)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs:1122–1340`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs#L1122-L1340)；[`crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs:1846–2080`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/tools/src/implementations/grow_build/task/coordinator_tests.rs#L1846-L2080)。
- peer：concurrent retry 单 run、stale probe 不能清 live peer、新 incarnation 不重放、bad token/forged source 拒绝、同 inquiry_id 改 payload 冲突、source disappearance 取消 target。[`crates/codegen/shell/src/coordination/runtime.rs:1602–1751`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/runtime.rs#L1602-L1751)；[`crates/codegen/shell/src/coordination/runtime.rs:1960–2205`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/shell/src/coordination/runtime.rs#L1960-L2205)。
- ACP：channel send-failed 与 recv-failed 被分别分类；child permission 正确路由，unregistered child Cancelled。[`crates/codegen/acp-transport/src/channel.rs:62–103`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/acp-transport/src/channel.rs#L62-L103)；[`crates/codegen/pager/src/app/acp_handler/tests/subagent_permission_routing_tests.rs:27–112`](https://github.com/LordCasser/grow/blob/0a0dd07cd3aa35d39365ae971df8f9b316185c9d/crates/codegen/pager/src/app/acp_handler/tests/subagent_permission_routing_tests.rs#L27-L112)。

### 9.2 检查过 diff 的代表性演进

1. `4c257777` — `build(acp): migrate stable v1 stack to rust sdk 2`：新增 protocol.rs，明确通过 schema::v1 保持 stable wire，重导出 ByteStreams/Responder/RequestCancellation；证据支持“SDK 版本升级不等于协议改成 agent-agent v2”。[commit](https://github.com/LordCasser/grow/commit/4c257777f95e2f15b926fa205225143c665b83b7)。
2. `c03a62fae8f879e93321d8c00cd4ad1ac6191ec7`（2026-09-10）— sideband questions 与 durable parent interventions：增加 interaction.rs、问答 source context 和通知事实；它是父子意见/指导通道演进，不是首次出现 Task 生命周期。[commit](https://github.com/LordCasser/grow/commit/c03a62fae8f879e93321d8c00cd4ad1ac6191ec7)。
3. `1d075b36bc4a305d5763060830cfb035471a25ad`（2026-09-28）— permission/subagent lifecycle hardening：diff 删除仅计数 InFlightGuard，新增 64/72 admission 边界；mode setter 变为 async ACK；增加 Rc/RefCell scope + independent request handling，并新增 concurrency_tests.rs（889 行）。说明本 SHA 的并发撤销保障来自明确后续补强，不应回投到早版本。[commit](https://github.com/LordCasser/grow/commit/1d075b36bc4a305d5763060830cfb035471a25ad)。

以上 commit 的 subject/date 来自完整 Git 历史；具体保证仍以前文 HEAD 实现/测试为准。没有以 commit 标题替代实际证明。

## 10. 事实 / 推断 / 未验证的最后界线

**事实**：deny-before-fast-path、hard eligibility、不可扩大 child ceiling、exact-call one-shot permit、child memory-only grant、durable receipt/Unconfirmed 语义、private peer v2 与 ACP v1 分离均有当前实现锚点。

**推断**：worktree 提供工作副本而非 per-child OS authority；ACP host FS/terminal 逃出 Grow 进程内 sandbox 覆盖；shared permission cache atomic rename 不等于跨 manager merge；同 UID 私有 IPC 不是 hostile tenant isolation。这些由调用边界推导，未进行攻击性运行验证。

**未验证**：本次没有执行测试、没有验证 Linux/macOS/Windows sandbox matrix、没有对全部 ACP management handlers 作 ACL 形式审计、没有证明所有第三方 MCP server/hook 子进程 launch 均安装相同网络限制、没有证明不合作文件 writer 的一致性或多进程 cache 线性化。看见 bounded subsystem 不能推导整个 transport bounded：ACP 与 coordinator mailbox 使用 unbounded mpsc，只在部分业务 admission 层实施上限。
