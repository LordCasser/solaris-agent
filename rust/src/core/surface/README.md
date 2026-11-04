# core/surface：从事实派生的只读视图

`surface/` 在读取时从提交记录派生 submission 终态、session 摘要与主 conversation 消息分页，是三层模型中 timeline 的用户侧投影。

## 架构位置与职责边界

职责参照 [arch_example/core/surface](../../../../arch_example/core/surface/README.md)。关键边界来自该文档：

- surface 不追加持久事件、不拥有执行任务，也不等同于完整 transcript。完整 transcript/export 是未来诊断视图，不能从现有文件名推断已交付。
- 公共边界由 session 的 activity/events、tool facts、response、context budget 等分资源读取构成，每种资源有独立 scope 和授权；读取授权在建立范围和交付时都要检查。
- 只拿到 activity 权限不代表能读取工具参数或附件；正文读取仍走独立 scope。

父模块声明在 [../surface.rs](../surface.rs)，上层职责见 [core/README.md](../README.md)。arch_example 在本目录列出的 progress、activity、preview、tool_event、facts 当前 Rust 树未设对应文件。

## 当前功能

F1 的最小投影、F3 的停止/检查点形态，加 F4 的消息分页、F5 的 tool 消息呈现与 F8 的 loop 调度段：

- `submission_view(record, turn)`：一条已收尾事实 → `Submission::wait()` 结果。输入绑定了 turn 时以 turn 为终态源（D2：终态唯一在 turn，输入只报投递态）；`completed` 带 `output`，`cancelled` 不带 code，`failed`/`blocked`/`discarded` 各带稳定 code——blocked 是可恢复检查点，discarded 是被级联丢弃的排队输入。
- `session_view(..., status, schedule)`：`Session::view()` 摘要（sessionId/channel/kind/status/createdAt）；status 由 session 推导（interactive 是开放 turn → 队列 → 最近 turn 终态），缺省为 open。`schedule` 由调用方给出时附上 `session.loop` 段，其他 kind 的形状不变。
- `loop_view(record)`：loop 调度段只投影调度事实——`status`（running/waiting/stopped/blocked）、`active`（是否仍有未收尾的轮）、`rounds`、`anchorAt`、`intervalMs`、`nextAt`，停止与受阻时追加 `stoppedAt`/`blocked`。固定输入的 requestId 与任何一轮的正文都不进入投影，因此调度读取权不泄露材料内容。
- `message_page(messages, cursor, limit)`：按物理下标分页公开消息。0 号 system 前缀是会话私有事实，不返回；`cursor` 被夹到至少 1，`limit` 必须 ≥1（否则 `invalid-input`），`nextCursor` 只在还有更多公开消息时给出。公开角色为 user/assistant/tool（F5）：tool 条目携带的是**有界投影文本**与配对字段（callRef/callId/name/isError），不是原始证据值。消息条目原样携带 `index`/`role`/`content`/`turnId`，因此调用方可以按稳定身份与路径顺序合并分页。

未实现：activity/facts/progress/preview/工具事件、用量聚合、观察流。整个 loop 的完成百分比不在投影面：`session.loop` 只说明调度在等什么，单轮观察结束不等于 loop 停止。

## 文件

| 文件 | 当前功能 |
|---|---|
| [`views.rs`](views.rs) | `submission_view` 终态投影、`session_view` 摘要投影、`loop_view` 调度段投影、`message_page` 物理下标分页与 `DEFAULT_LIMIT`（含自检）。 |
| [`usage.rs`](usage.rs) | 空占位；在固定快照上按范围聚合原 attempt 的计量。参见 [arch_example/core/surface/usage](../../../../arch_example/core/surface/usage/README.md)。 |

`usage.rs` 是单文件叶模块，没有子目录；父模块在 [../surface.rs](../surface.rs) 中以 `mod usage;` 声明。

## 共同合同

- [根 openspec](../../../../openspec/) · [interactive-channel](../../../../openspec/specs/interactive-channel/spec.md)（重连与跨输入补历史） · [loop-channel](../../../../openspec/specs/loop-channel/spec.md)（每轮可查询的进度）

[上一级](../README.md)