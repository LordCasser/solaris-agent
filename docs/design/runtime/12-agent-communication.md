# 12. 对话间通信

## 12.1 范围与开关

channel 可以启用同 session 内调查 conversation 之间的 ask/send。默认关闭；开启后的范围固定为同一 channel、同一 session 内，不能因为 channel 相同就跨 session。首版不提供跨 channel、跨进程、广播或共享消息服务。

```ts
const hunting = defineInteractiveChannel({
  name: "threat-hunting", version: 1,
  conversation: huntingConversation,
  delegateTargets: { endpoint: endpointInvestigation, identity: identityInvestigation },
  communication: true, // 缺省 false；同时启用 ask/send
});
```

workflow 也可配置 communication；用于调查角色及其委派对话。generation 不接受该配置；plannedInvestigation 的 planner/reporter 仍无工具。workflow 入口没有 conversationId，不能作为通信目标；通信只发生在实际创建的角色及委派对话之间。开启通信不赋予新的委派权限，不改变模型委派创建入口禁止递归委派的规定。

SDK 在启用时把 conversation_message 纳入调查角色的 tools 上限及缺省 modelTools，登记一个通信工具，mode 只有 ask/send；调用来源取当前工具调用和 conversation，不接受模型自报 sender、channel 或 session。工具与普通 MCP/native 调用一样经过权限检查，通信开关不是授权凭据。角色显式收窄 modelTools 时仍须包含 conversation_message 才能发起通信。接收方须为该开关下参与调查的角色；无工具规划/报告角色不因同 session 而成为接收方。

主对话、父子及兄弟调查对话可互相通信。请求准备时提供可见目标的 conversationId、角色名和活动状态，来自现有 conversation/归属记录，不另建实例注册表或发现服务。只能访问授权范围内的目标；同 session 不自动允许读取兄弟对话全文。

初始化锁定开关与相关角色配置。新默认配置关闭只影响新 session；旧 session 继续原配置及当前授权。删除实际依赖的实现仍按第 4 章 blocked，不自动迁移。

## 12.2 一个入口，两种语义

```ts
// 模型工具参数；来源和幂等身份由运行时注入。
conversation_message({ mode: "ask", target: "<conversationId>", content: "已核实哪些登录来源？" });
conversation_message({ mode: "send", target: "<conversationId>", content: "发现关联账号 B，请在原调查范围内关注。" });
```

| 模式 | 行为 | 返回 |
|---|---|---|
| ask | 通过 sideband 的 conversation 模式，从目标完整有效上下文分支问答 | answer、sourceCommit，或明确错误 |
| send | 持久接纳一条给目标当前 turn 的补充消息，在安全边界加入目标上下文 | messageId、accepted；不承诺已经阅读或采纳 |

两种模式都要求发送方工具 invocation 有效、目标存在且具有活动 turn。新接纳时，双方均须通过第 5.5 节沿归属链的执行资格检查；目标的创建批次已被明确中断，即使 child 尚未标记取消，也不再接纳 ask/send。先查原工具调用是否已完成接纳，再检查新操作准入；恢复已完成的发送工具只读取原回执，不因目标已结束而再次发送。新请求不能以自身为目标，也不能重开已结束 child，不接收任意路径、凭证、工具配置或可执行代码。

content 为有长度上限的非空文本；上限和每 turn 通信次数由部署统一锁定，使用现有工具调用计数限制，另限制每个接收 turn 待消费消息数及总字节数。超过容量返回工具错误，不扩建队列。send 在模型输入中是来自其他 conversation 的 user 消息；其来源必须保留，不能冒充真实用户授权或已核实事实；第 1.7 节权限分类从持久来源区分内部对话消息与真实业务输入，不按 role=user 判断授权。

## 12.3 Ask：等待回答，不等待目标 turn

ask 借鉴 Grow 的无工具上下文问答。它不把问题提交为目标的新 submission，也不要求目标正在运行的模型先停下回答。目标快照、问题、模型配置、原来源提交序号在发送方工具调用记录的检查点固定；来源读取权须满足双方当前范围，调用目标 endpoint/BYOK 也必须在双方共同授权范围内。

ask 通过第 11.6 节的 sideband conversation 模式执行，保留目标完整有效上下文及其指令；在分支末尾追加问题和来源说明，不能降为公开消息摘录或静默截断。来源截止于闭合边界，回答明确对应 sourceCommit，不声称知道尚未提交的调查结果。

输出上限为 min(目标输出上限, 4096)；完整请求放不下时失败，不递归压缩目标，不自动切换材料模式。禁止新工具调用、截断及空回答。结果不写进目标历史，只作为发送方原通信工具的结果进入其上下文。

sideband 的准备结果保存在原 conversation_message 工具检查点，调用经统一 sampler，使用该工具的有限 attempts、usage 与不晚于发送方 turn 的期限。cache=off，不更新目标估算校正。协调工具不占外部工具许可，不增加独立 ask 执行实体、子 conversation 或新的等待关系。

因此 child 问正在等待自己的父对话，或兄弟同时互问，都不会产生 turn 相互等待：每次问答是独立的一次模型请求，不会再调用 ask/send。已接纳后目标正常结束不使快照失效，也不把目标 child 保持为活动；发送方取消则终止问答。session 取消覆盖发送方工作。

重启从工具检查点恢复原快照和次数；回答已保存便只处理原结果，不重新采样、改用目标最新历史或为此解析目标 BYOK。只有确需再次调用模型时才取得本次凭证，未保存的调用可能重发并重复计费。结果使用前按第 1.5 节检查冻结输入的来源权限；恢复派发前缺权保持 blocked，原期限与取消仍生效。

运行中在最终工具结果提交前确认无权交付回答时，只涉及本次 ask 则使该工具失败，模型只收到服务生成的错误码和说明，不携带回答或其正文片段；候选留作受原权限限制的内部记录。整个主体或 channel 撤权仍按第 1.5、5.5 节停止相应输入。最终工具结果已提交则保留终态，后续生成发送该正文时仍检查来源，不改写旧结果或重新采样规避撤权。这里沿用工具结果处理和失败路径，不增加结果待审批状态。事实查询不能代替目标最终任务结果，父级仍按原委派路径等待并核验最终回答。

## 12.4 Send：接纳、消费与 turn 结束

send 投递本身不调用模型、不等待目标回复；若 conversation_message 被列入权限分类，投递前仍按第 1.7 节采样，permission 用量归发送方工具调用记录。以发送工具 callRef 作为稳定 messageId，在同一 session commit 中保存发送工具的固定 accepted 回执、模型结果及终态与目标接收记录：来源 conversation、目标 conversation、目标 turn、正文及接纳序号。目标 turn 必须在此提交视图中仍为 active。无需跨文件确认或单独消息数据库；恢复同一工具调用时直接读取原 accepted 结果。

消息固定属于接纳时的目标 turn，不流入后续用户输入或下一调查阶段。在第 5.1.1 节的安全边界，待收消息按接纳顺序与外部 pending 输入合并；将 role=user、来源为内部对话的消息 entry 与消费状态同批保存，之后准备下一请求。准备结果尚未保存便重启也不重复追加已消费消息。entry 保留 senderConversationId、messageId 和目标 turn；前端显示为来自其他对话的消息，不能显示成用户亲自发言。工具批次未闭合时不能消费，不能夹在 assistant tool_calls 与对应结果之间。内部 send 不触发外部用户的 interrupt，请求冻结后的网络重试也不加入新消息。

send 与最终回答的竞争按第 5.1.2 节处理：先接纳消息则处理后继续生成；先提交回答终态则后到 send 返回 target-finished。继续使用原 turn 的额度和期限；额度耗尽则明确失败，未消费消息标为未处理，不能无限延长 turn。

目标保存失败或取消决定时，同批将尚未消费消息标为未处理；已消费消息保留事实。accepted 不等于 consumed，更不等于模型遵循。发送方正常结束或之后取消不撤回已接纳消息；不增加撤回协议。目标不能因待收消息创建 submission 或新 turn，owned child 仍只接纳一次业务输入。

接收记录随 main.jsonl 恢复。已消费消息不会再次追加 entry，未消费消息仍绑定原 turn；进程重启不产生第二次 send。消息进入上下文后参与正常预算与压缩；生成准备时新消费的消息与当前输入一样保留，不能立即被选作可删除前缀。消息消费状态不依赖摘要文本，历史压缩不删接纳及消费事实。

## 12.5 调度、场景与观察

ask/send 不改变 child 创建归属。创建方仍监督原 child，兄弟通信不建立生命周期归属或通用等待边。ask 属于发送方工具批次，回答结束前该批次不闭合；send 的工具调用在持久接纳后结束，目标独立按既有调度继续。

| 场景 | 开启后的用途与限制 |
|---|---|
| 单次生成 SQL | 禁用，保持无工具的一次生成 |
| 告警 workflow | 同一调查阶段的角色与活动委派对话互问或补充证据；通信不修改计划，planChange 仍随 StageResult 由入口校验 |
| 威胁狩猎 | 主对话与活动子对话、兄弟子对话按需交换信息；用户后续输入仍走已配置的输入模式，可选 steer 与明确 interrupt，见第 2 章 |

进度使用现有工具活动投影，显示“询问目标”或“消息已接纳”；不把 send 当作回复完成，不为进度另采样。公开内容仍经过数据过滤。当前不新增 HTTP 通信 API，调用方只通过既有输入驱动业务对话。

## 12.6 验收

- 开关关闭、generation 配置通信、跨 session/跨 channel、不可见目标或目标创建批次已被中断：拒绝新接纳，不创建记录或模型调用；不等取消逐个写到 child。
- 父等待 child、child ask 父；兄弟互 ask；模型并发为 1：不形成主 turn 等待环，调用有界。
- send 与最终回答并发：按提交顺序决定处理新消息或拒绝；不漏掉已接纳消息，也不重开已完成 child。
- send 接纳后、工具响应前重启：返回原结果，不重复投递；消费提交后重启不重复追加历史。
- ask 请求后重启：复用快照、期限和计数，已保存回答不重发；权限撤销阻止后续调用和结果读取。
- ask 候选已保存但未提交最终工具结果：恢复缺权时 blocked，运行中确认该问答无权交付则返回无正文的工具错误；已提交结果不因后来撤权改写终态。
- 消息洪泛、无剩余轮次、目标取消：容量及期限生效，未消费记录有明确结果，不流入下一输入。
- ask 完整上下文超预算或无权访问：拒绝，不截断、不写回目标；send 消费后的 user entry 保留内部对话来源。
- 通信与提前压缩并行：来源记录保持不变，新消息在安全边界消费，已冻结请求及旧摘要不覆盖新消息。

通信的参考事实及采用范围见附录 A.16、A.17。
