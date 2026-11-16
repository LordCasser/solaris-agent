# Conversation：谁推进原来的 turn

## 职责

- 一个 conversation 保存独立的对话历史。
- 一次 turn 可以跨多次模型调用、工具回执和内部材料投递。
- 模型返回一次完整响应时，驱动器仍需判断是否要执行工具、处理已接纳的补充、等待子项，或者将当前结果交回创建者。
- 这个判断需要同一个 turn 的事实；把它分散到 HTTP、模型协议或每种 channel 里，会得到互相冲突的结束条件。

[调查执行实现](../../../python/src/solaris_agent/core/execution/_conversation.py) · [共同执行边界](../../../docs/design/runtime/11-execution-boundaries.md)

## 文件各自拥有的判断

### [configuration.py](../../definitions/conversation.py) · 用什么模型、工具、期限和完成条件

接收由创建入口选定的普通 conversation 配置及输入绑定。 [文件设计](../../definitions/conversation.md)

### [conversation.py](conversation.py) · 确定上下文和监督归属

标识当前 conversation、所处 submission、原历史以及创建方。 [文件设计](conversation.md)

### [turn.py](turn.py) · 表示一次处理的继续位置

同一个 conversation 可以保有历史，而每次处理有自己的 turnId、期限、有效工具、模型或工具批次位置和终态。 [文件设计](turn.md)

### [react_loop.py](react_loop.py) · 按已提交事实决定下一步

读当前 turn、已冻结请求、已配对的 call 以及 pending 消息。 [文件设计](react_loop.md)

### [inject.py](inject.py) · 内部材料如何被持久接纳

目标结构中供发送方复用的投递操作。 [文件设计](inject.md)

### [inbox.py](inbox.py) · 目标何时实际消费

按目标 turn 和接纳次序定位 pending 消息。 [文件设计](inbox.md)

### [sideband.py](sideband.py) · 辅助采样的未来设计位置

ask 的输入是目标 conversation 的闭合快照；阻塞摘要的输入是明确选中的闭合历史区间。 [文件设计](sideband.md)

### [delegation/](delegation/README.md) · 多个 conversation 之间的关系

- 创建、取消和等待都以父子关系为依据。
- ask 与 send 额外涉及材料来源。
- 它们使用这里的 conversation/turn 身份及同一 session commit。
- 局部执行可以并行，各次采用仍经过资格和停止顺序的核对。

## 三类输入在同一时刻到达

- 假设交互输入 I0 的请求 R 已发送，当前工具回执尚未配齐。
- 下表描述目标示例的分工。
- 第一行已有公开合同；第二行是待定的外部能力；第三行是内部机制设计，已有 send 的持久接纳和安全消费语义可作依据。

| 到达的内容 | 接纳者和目标 | 唤醒与交付边界 |
|---|---|---|
| followUp：“接下来再查主机 B” | interactive 的 follow_up 接纳另一个 requestId，排入当前分支的后续 turn | 空闲可开始工作；忙时保持队列顺序。I0 成功收尾后才纳入下一项；I0 停止造成的队列丢弃按原合同处理 |
| steer：“当前主机只看最近一小时” | interactive 的 steer 针对指定活动 turn，须先定义其控制资格和输入回执 | 目标要求推进到下一次安全准备边界。当前请求／工具不被抢占，重试 R 仍用原 payload。目标 turn 已结束时如何答复须在公共合同中确定 |
| inject：“来自子调查的事实 E” | 内部调用方沿 inject 把有来源的材料投给原 turn | 自身不启动新工作；运行中的循环可因仍有待收材料而继续。下次允许消费时写入历史，随后构造新的模型请求 |

## 回执与队列

- 系统工具回执已有所属的 ToolCall；返回的 SKILL 正文和工具证据摘要由 receipt 配对后进入历史。
- 如果再经 inject 投递一次，会把一次动作伪装成两份材料。
- interactive 的外部队列与 conversation 的内部收件也分别保存各自真实身份。

[交互入口](../execution/interactive/README.md) · [工具证据与回执](../tool/README.md) · [外部参考及差异](../../REFERENCES.md)

## 终态与消息的竞争

- 当候选回答和 send 同时到达，提交次序决定观察到的结果。
- 若原 turn 先取得终态，send 返回目标已结束。
- 若消息先获接纳，终态提交必须看到 pending，允许目标处理补充后再判断。
- 模型在消息到达之前已经给出的候选不能直接越过它完成。
- 对该边界的验证需要在授权等待、采样返回和最终提交之间分别插入消息。
- 仅验证正常路径能收到一条消息，不能覆盖迟到候选。

[委派合同](../../../openspec/specs/conversation-delegation/spec.md) · [父模块](../README.md)

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)
