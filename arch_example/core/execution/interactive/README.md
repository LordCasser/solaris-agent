# Interactive

## 职责

- interactive 让 session 持有一条持续的主 conversation。
- session 串行接纳输入、锁定每项输入的配置与分支。
- 本 channel 连接输入队列和主 conversation 推进。
- conversation/core 负责冻结历史、模型请求和工具批次。
- 持久消息、终态、观察快照及 partial 的范围由 session/read 和消费方 投影，不由 channel 维护第二份 transcript。

## 文件

- [`definition.py`](../../../definitions/interactive_channel.py) · [文件设计](../../../definitions/interactive_channel.md)　主 conversation 配置及队列上限。
- [`main_conversation.py`](main_conversation.py) · [文件设计](main_conversation.md)　建立或取得 session 的主 conversation，并把已接纳输入送入新 turn。
- [`follow_up.py`](follow_up.py) · [文件设计](follow_up.md)　接纳 busy 时到达的 followUp，并在前项完成后按 FIFO 开始下一 turn。
- [`steer.py`](steer.py) · [文件设计](steer.md)　目标设计中的 steer 控制入口，接收对活动 turn 的新指令并返回接纳或拒绝结果。

## 预览与重连

- 运行中的正文 delta 是进程内按 `requestRef+attempt` 保存的临时预览，再由 session watch 投影给各异步观察者。
- partial 不归某条连接所有，也不作为持久消息。
- 失败、取消、重试和终态必须清除对应 attempt 的 preview。
- 只有完整响应采用后才成为持久消息。
- 重连通过固定 branch/head/commit 边界补历史，当前分支改变后重建 surface。
- 旧连接迟到的事件不得污染新连接或新分支。
- reasoning block 保留类型，不能把签名或 opaque 数据展示成推理文本。

## steer 目标边界

- `steer.py` 的目标语义是把已接纳 steer 放到下一次请求的安全准备边界消费。
- 它不能改写正在发送的冻结请求。
- 若当前请求之后没有下一请求，或 turn 恰在授权/提交竞争中结束，目标 turn 已结束时如何处理仍未定。
- 本文件只记录目标边界，不表示当前 SDK 已提供 steer。
- 验证应让旧 attempt 仍在流出时接纳 steer，确认其 payload 不变且新指令只影响后续安全冻结点。
- 另用屏障制造 steer 接纳与 turn 终态竞争，记录策略未定，不预设结果。
- 共享行为见 [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md) 的能力声明与正文隔离要求、[session-service](../../../../openspec/specs/session-service/spec.md) 的当前授权。
- 回归导航：[TypeScript interactive recovery](../../../../typescript/test/interactive-recovery.test.ts)、[Python protocol lifecycle](../../../../python/tests/test_protocol_lifecycle.py)、[Rust runtime](../../../../rust/tests/runtime.rs)。
- 语言原生接口见 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)
