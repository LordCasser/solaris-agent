# conversation:主 conversation、物理消息历史与 turn 记录

## 用途:

interactive 主 conversation 的持久事实层:conversation 记录、按物理下标追加的消息历史(含前缀系统消息)、被纳入的输入在其启动批次获得的 turn 记录(running→终态闭合)。

## 架构位置与职责边界:

- conversation 拥有历史和 turn,session 拥有输入幂等、队列和提交边界;本模块提供记录构造器与重放读取,写入批次由 session 组装提交,turn 的推进决策在 [core/execution](../execution/README.md)。
  - 委派子 conversation 复用本模块的消息/turn 机制,关系层(创建/等待/通信/级联)在 [core/conversation/delegation](delegation/README.md)。
  - 职责详情见 [arch_example/core/conversation](../../../../../arch_example/core/conversation/README.md)。

## 当前功能(F4+F5+F6+F7+F8+F8.5):

- `init_changes(instructions)` 产出首建批次——conversation 记录(`conversation:main`,含 conversationId、messageCount 与自身 journal 键 `key`)加物理 0 号前缀消息(guard 围栏+声明指令,组装对齐 generation baseline,见 [core/context](../context/README.md));
  - `new_turn` 为即将纳入的输入构造 running turn(排队输入没有 turn),`closed_turn` 以 status+output/code(以及失败原因允许的 `details`)写终态——终态唯一归 turn,输入只保留投递态;
  - `append_messages` 按 `message:{conversationId}:{index}` 追加消息(user/assistant 正文、assistant toolCalls、tool 回执同构),
  - 一批多条 append 共享单个最终 count bump(批内 id 唯一,bump 目标为记录自带的 `key`,故同一 session 内多个 conversation——主对话、workflow 调查与委派 child——互不干扰);
  - `read_messages` 从重放记录按物理下标收集完整消息列表,缺失或错位即 corrupt-session。
  - **统一投递层(`inbox.py`,F8.5)**:人的输入(`session.submit`)与机器投递(`conversation_message` send)共用同一套五段机制,
  - 记录形态仍分两种——`input:<requestId>` 是公开业务事实(next-turn 目标,进 view/messages)、`inbox:<messageId>` 是内部协调事实(next-step 目标,不进公开投影),
  - 两者身份、授权动作与 claim 边界都不同,
  - 合并会破坏"外部输入是业务事实、内部投递是协调材料"的区分。
  - `deliver` 只跑前四段并返回待提交批次+唤醒决定,提交与唤醒都由调用方按自己的批次落地;`claim` 只标记交进来的那次快照,故快照解析期间新到的消息留给下一次消费,崩溃在"消费前"可续、在"消费后"不重复。
  - workflow 调查 conversation 记录键为 `conversation:investigation:<稳定key>`(loop 轮次追加轮序: `conversation:investigation:r<轮序>:<稳定key>`,见 [records/checkpoint](../../records/README.md) 与 [core/execution/workflow](../execution/workflow/README.md));
  - F7 委派 child 记录键为 `conversation:child:<父turnId>:<稳定key>`,记录额外携带 parent 链/generation/target/material/status(见 [delegation](delegation/README.md))。

## 文件

- `__init__.py`:包入口,再导出记录构造器与读取。
- `main.py`:conversation 记录键、首建批次、turn 记录构造(纳入时 start/终态 close)、消息追加与物理历史读取。
- `inbox.py`:统一投递机制(F8.5)——`deliver(target, locate, accept, authorize?)` 跑前四段(定位→授权→接纳→唤醒)并返回待提交批次与唤醒决定,
  - `wakes(target)` 决定 next-turn 是否请求推进、next-step 是否只登记,
  - `claim(batch, conversation, marks, entries)` 跑第五段(把一次确定集合的追加与标记同批写入)。
  - 本身不提交:提交边界归调用方,因为每种记录形态必须落进各自已承载其事实的批次。
- `delegation/`:受监督委派关系层([README](delegation/README.md),F7)。

## 共同合同:

- [根 openspec](../../../../../openspec/) ·
  - [interactive-channel](../../../../../openspec/specs/interactive-channel/spec.md) ·
  - [conversation-delegation](../../../../../openspec/specs/conversation-delegation/spec.md)(委派关系层见 [delegation](delegation/README.md))
