# workflow:workflow channel 的执行编排

**用途**:F6 workflow 执行策略——按持久检查点驱动宿主 `advance` 阶段循环、提供公开句柄 `WorkflowContext`、运行隔离调查 conversation(复用 F5 工具全链路含 end 候选)。

**架构位置与职责边界**:本包是 [core/execution](../README.md) 的第三种策略,被 session 的驱动任务调用;检查点记录形状与 journal 键归 [records/checkpoint](../../../records/README.md),session 侧接纳/取消/恢复协调归 [session](../../../session/README.md) 的 `workflow.py`,共享模型轮次在 [core/execution/round](../README.md),工具批次/回执/证据归 [core/tool](../../tool/README.md)。本包不拥有输入幂等、队列或停止决定。职责详情见 [arch_example/core/execution](../../../../../../arch_example/core/execution/README.md)。

**当前功能**(F6):

- `run.run_workflow(session, submission, record)`:阶段循环——每次以最新已提交检查点的克隆调用宿主 `advance(checkpoint, ctx)`(同步或协程均可),阶段结果经 `ctx.save` 落为新检查点 revision,终态经 `ctx.finish`;advance 未保存也未完成 → failed/`workflow-no-progress`(防无限循环);ModelError/TimeoutError/ServiceError 统一经 `fail_or_block` 映射(authorization-unavailable 落 blocked 检查点),宿主未预期异常由 session 驱动兜底落 internal-error;每次调用后关闭 ctx(句柄只在本次 advance 内有效)。
- `context.WorkflowContext`(包根导出):`request(key, configuration, material?)` 无工具单采样(走 generation 消息组装与 attempt 语义,结果文本按稳定 key 缓存进检查点 `requests`,同 key 二次调用直接返回已保存文本;成功的 attempt 与缓存**同批提交**,崩溃窗口内不会出现「已作答但未缓存」而重采样);`investigate(key, configuration, material?)` 创建/复用隔离调查(completed 条目直接返回候选;active 条目续跑;否则新建 conversation 并登记);`save(value)` 以顺序键 `"1","2",...` 存入 `saved` 并落新 revision;`finish(output)` 经 channel `read_output(output, state)` 终验(非 ServiceError 异常 → failed/`invalid-output`)后完成输入;`tool_facts(callRef)` 投影已提交调用事实(callRef/name/status/prepared/error);`read_tool_value(callRef)` 复用 F5 证据再水化读取内联值或 artifact 原值;两者都**绑定本 submission 归属**(call 与其 turn 的 requestId 必须等于本次输入,别处的 callRef → `invalid-workflow-call`,且被拒时连授权都不发起),并按产生该事实的工具发 `check_tool("read", tool)`——access 携带 `tool` 与该工具声明的 `sources`。`save`/`finish` 在提交前复查停止、期限(`deadline`)与当前执行授权(不明 → blocked),阶段或最终成功不得越过已生效决定。稳定 key 形状 `^[A-Za-z0-9][A-Za-z0-9_.:-]{0,63}$`(兼作 journal 记录 id 片段),非法或句柄失效 → `invalid-workflow-call`;`tool_facts`/`read_tool_value` 前置 action=read 授权。
- `investigation`:隔离调查 conversation——`create` 在同批写入 turn 记录、conversation 记录(`conversation:investigation:<稳定key>`,loop 轮次为 `conversation:investigation:r<轮序>:<稳定key>` 以免同 key 跨轮互相覆盖;记录携带自身 journal 键 `key` 与配置名)、系统前缀(guard 围栏+配置指令+自动 end 完成义务)、开口材料消息,并把 `{conversationKey, status:"active"}` 登记进检查点 `investigations`;`Investigation` 载体镜像 Session 上工具链读取的全部属性(journal/protocol/channel/principal/授权回调/call 记录/自身 conversation 与消息,generation=0),使 F5 的 `run_batch`/回执/证据直接作用于调查自己的 conversation 与 turn;活动载体在 session 内以**自己的 conversation 记录键**(`carrier.record_key`)索引,故同一 session 的多个调查(含不同轮次)不会互相顶替;`drive` 循环复用 [round](../README.md) 冻结请求(模型/采样取自配置,工具面=配置工具+read_artifact+按配置 end schema 生成的 end,channel 声明 delegation 时另注入协调系统工具),并按 channel 声明的 `limits.maxModelCalls`/`maxToolCalls` 给该调查设上限(模型轮按本调查已提交的 assistant 消息计、工具调用按批次算,超出使输入 failed/`model-limit`|`tool-limit`——遗漏 end 的纠正循环与被禁 end 的循环因此有界),每轮前经委派轮前钩子(恢复挂起的 observe 等待、消费已接纳内部消息),模型结果交回时先复查输入是否已收束(P0-A:已取消的调查不可被迟到 end 改写为 completed,迟到结果丢弃并按收束原因等价收尾);进 batch 前的复查不解除授权窗口,共享批次链对调查的每个调用在派发前再复查一次输入是否已收束(见 [core/tool](../../tool/README.md)),停止落盘后的调用按收束原因闭合为 not-executed、零外部动作。完成(end 候选)前经 `ready_to_finish` 消费消息并等待本 turn 委派 child 终态([core/conversation/delegation](../../conversation/delegation/README.md));普通文本停止按遗漏 end 纠正——原文与运行时反馈同批入历史后继续循环(文本不构成成功候选),standalone end 经配置 schema 校验后以参数为候选,与 turn 闭合、检查点登记同批提交(`commit_candidate` 对非 active 条目拒绝改写);`restore` 从重放的 conversation 记录重建活动调查载体。

调查的成功只能来自有效 end 调用;`missing-end-schema`(配置无 end schema 即用于调查)在模型调用前拒绝。直接 request 与纯程序流程不属于该完成合同。

**文件**

- `__init__.py`:包入口,再导出 `run_workflow` 与 `WorkflowContext`。
- `run.py`:阶段循环驱动与错误映射。
- `context.py`:`WorkflowContext` 公开句柄与直接 request 采样链。
- `investigation.py`:隔离调查载体、创建/恢复、工具循环与 end 候选提交。

**共同合同**:[根 openspec](../../../../../../openspec/) · [workflow-channel](../../../../../../openspec/specs/workflow-channel/spec.md)
