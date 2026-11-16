# conversation：谁推进原来的 turn

一个 conversation 保存独立的对话历史;本模块推进其中每次 turn:一次 turn 可以跨多次模型调用、工具回执和内部材料投递,模型返回完整响应后仍要判断是执行工具、处理已接纳的补充、等待子项,还是把结果交回创建者。

## 架构位置与职责边界

本模块只管"这一轮怎么继续",不管"现在该启动哪份工作"——后者归 [execution](../execution/README.md)。
- turn 所需的模型输入由 [context](../context/README.md) 派生,工具动作由 [tool](../tool/README.md) 执行,候选结果仍经 [session](../../session/README.md) 的提交边界采用;
- 多个 conversation 之间的创建、取消与等待以父子关系和同一 session 提交为依据。
- 把结束条件分散到各入口会得到互相冲突的终态,因此这些判断留在本模块。

本模块拥有已提交的**记录形状与解析**(消息的物理位置、turn 的终态字段),但不追加 Journal、不持有队列、不决定丢弃:[session/interactive](../../session/README.md) 在提交边界调用这里的构造函数生成 change,并用同一套解析校验重放记录。

子模块 [delegation](delegation/README.md) 在同一 conversation 记录模型上建立受监督的父子关系:一个 conversation 可以创建同 session 的 child conversation,与它并行推进,再观察、等待、问答或停止。父级与子项共用同一提交边界与同一外部输入的期限,差异只在记录身份与锁定工具集。

扩展阅读:
- [arch_example/core/conversation/README.md](../../../../arch_example/core/conversation/README.md);
- 共同合同:[conversation-delegation](../../../../openspec/specs/conversation-delegation/spec.md)、[interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)。

## 当前能力

F4 已实现 interactive 主 conversation 的记录与投影,F5 扩展了工具调用与回执消息:

- **主 conversation 与私有前缀**:session 初始化批次内的 `conversation` 记录与物理 `message:0`——角色 system,正文为 L0 材料隔离围栏(`guard.md`)加 channel 声明指令。前缀只有物理这一份,模型输入不重复拼接,公开历史不返回它。
- **追加式消息**:
  - `message:<index>` 用物理下标做记录 id 与稳定身份,`parseMessage`/`loadMessages` 校验形状与位置连续(0..n-1),缺号即 `corrupt-session` 503;
  - 消息不重写、不改写顺序。
  - 每条消息携带产生它的 turn 的 `turnId`(私有前缀先于任何 turn 写入,因此没有);
  - `requestId` 是开启该 turn 的首个输入,两字段并存。
  - 角色含 `tool`:assistant 消息可携带 `toolCalls:[{callRef, id(=providerCallId), name, arguments}]`(工具批次的声明；带内部已采用 `responseRef` 时 content 与完整有序 `blocks` 保存原响应正文，无引用时 content 为空串),tool 回执消息携带 `{callRef, name, content(有界), isError}`;
  - `loadMessages` 同时校验配对——每个 assistant 声明的 callRef 恰好收到一个回执、回执必须引用已声明的 call,违者为 corrupt-session,因此重放后的历史不存在悬空 tool_call。
- **turn 记录**:
  - 键 `turn:<turnId>`——`turnId` 出生即固定,是 turn 自己的身份;
  - 记录体另存开启该 turn 的首个输入 `requestId`、running 与 completed/failed/cancelled/blocked 终态、`output`(文本回答或 end 收束后的参数对象)/`code` 与起止时间；
  - 普通主回答可携内部 `responseRef` 指向本次实际已采用请求，output 仍为原 text，完整 blocks 只在 assistant 消息；
  - 以及主 turn 纳入外部输入后可选的有效 `deadlineAt`(只收紧,各输入原期限不改写)。
  - 一个 turn 可包含多个 submission、一个 submission 至多绑定一个 turn,故键不能取输入的 id:`loadTurns` 按 `turnId` 建索引并校验键=记录体的 `turnId`,冷重放读回同一张表。
  - `open(turn)` 表示仍占用 conversation 唯一的 turn 槽(running 或 blocked),终态字段由提交方一次写入。

- **消息 id 归属**:
  - `messageChange(message, scope?)`——主 conversation 用纯物理 id(`message:<index>`),带 scope 时用 `message:<conversationId>:<index>`,使同一 session 内的隔离调查(workflow,见 [execution/workflow](../execution/workflow/README.md))与委派子项各有独立的消息命名空间;
  - `loadMessages` 只收主对话的纯下标 id,不把他 conversation 的消息算进它的历史。
  - `checkPairing` 导出,供其他 conversation 在重放后校验同一配对合同。

F7 由子模块 [delegation](delegation/README.md) 提供:子项记录 `conversation:child:<父turnId>:<key>`、inbox 记录 `inbox:<callRef>`、四个保留协调工具(create/observe/cancel/message)的 schema 与派发、等待环检测与显式恢复。
- 子项消息沿用同一 `message:<conversationId>:<index>` 命名空间,主对话的 `messages()` 投影只读纯物理 id,因此子项正文与 delta 不进入主对话公开流。

### **同步投递 staging**:

- [inbox.ts](inbox.ts) 的 `deliver` 供普通 interactive `submit`(next-turn)与 delegation `send`(next-step)共用,按 locate → 既有 authorize → stage 返回原批次、原接纳记录与 `wakeup = next-turn`,错误原样传播。
- `claim` 只合并调用方已确定 pending 集的消费修订与原物理消息;
- 空集不产生 change。
- 最终提交、幂等、branch、队列、句柄登记和执行仍归原调用方,不新增状态或授权问询。

branch/head 与 rewind 索引在 [records/timeline.ts](../../records/timeline.ts) 的 `chain`/`visible` 与 [session/timeline.ts](../../session/timeline.ts)，不在本模块。
- 压缩替换区间由 [context/compaction.ts](../context/compaction.ts) 的 `closedRange`/`replacementBlock` 与 [execution/compaction.ts](../execution/compaction.ts) 采用。
- 正文 delta/partial 不写入本模块消息；
- 预览在 session watch 与 surface activity，汇总正文流仍未实现。

## 文件

- `conversation.ts`:
  - `ConversationMessage`(含内部可选 `ContentBlock[]` blocks/responseRef、`ToolCallEntry`/tool 回执字段，以及已消费内部消息的转述来源 `sources`（非空唯一字符串，进日志不进 wire）；引用正文验证由 storage 拥有)/`ConversationRecord` 形状、
  - `CONVERSATION_ID`/
  - `PREFIX_INDEX`、
  - `conversationInit`(初始化批次:conversation + 私有前缀)、
  - `messageChange(scope?)`、
  - `isPrefix`、
  - `parseMessage`/
  - `loadMessages`(形状、位置连续与 call/回执配对校验)、
  - `checkPairing`。
- `turn.ts`:
  - `TurnRecord`/`TurnStatus`/`TurnOutcome` 形状（completed 的内部可选 response 只交接实际 ref 与 blocks;
  - failed 的可选 `details` 是原因被允许保留的上游 token 诊断）、`open`(是否占用 turn 槽)、`turnChange`、纯 `terminalTurn`（仅 completed 保存可选 ref，不复制 blocks;
  - 仅 failed 写可选 `details`，blocked 检查点与其它终态都只留 code）、`parseTurn`/`loadTurns`。
- `inbox.ts`:`TargetKind`/`Delivery`、同步 `deliver` 定位/既有授权/staging 与 target wakeup 决定、纯 `claim` 消费修订和消息组批;不写 Journal、不持状态。
- `delegation/`:受监督父子对话——[子模块 README](delegation/README.md) 逐文件说明创建、观察/等待、ask/send、取消、等待图与恢复。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
