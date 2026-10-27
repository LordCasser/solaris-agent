# 共享 conversation 委派执行

状态：根合同先行，三语言实现及受控验收完成。

以 [根合同](../../../specs/conversation-delegation/spec.md) 为准。workflow 的一个 active 仍指向一个父调查，interactive 的一个主 turn 仍串行；父及多个子 conversation 在共享 session 的提交边界之外并行等待模型/工具。生命周期工具创建后立即返回，观测可挂起原 ToolCall，取消针对子树；通信沿既有 ask/send 设计。生命周期限于 create/observe/cancel；ask/send 只负责结果问询和材料补充。ask 可读取已终结 child 最近已闭合快照，send 只接纳活动 turn。不要为工具回执、child 状态和等待再建第二份任务账本。

父子归属、代数和出生工具上限保存于 conversation；创建/通信以原 callRef/key 去重。系统工具身份由 SDK 分派，不能执行宿主同名回调。普通工具批次继续串行；多个子项的并行由各自 conversation 执行推进获得。根为第 0 代；达到上限同时移除创建 schema/提示并在真正接纳处拒绝。

等待基于提交通知与事实复查，父级不占模型/工具许可。wait=true 挂起原观测 ToolCall，不轮询、不采样；通知只唤醒，不作为结果。注册唤醒后复查已提交事实，恢复沿原未完成 ToolCall 显式 resume，不创建等待任务资源。完成通知不自动追加 synthetic 输入或启动模型轮次。ask 采用目标最近闭合快照、无工具独立采样，计入原工具调用的模型额度与 usage，结果归发送方原 ToolCall；send 原子接纳，在安全边界消费。最终成功与 send、子树收尾在提交中复核。

原实现的 stop、partial、校验和恢复以单主执行为前提，必须局部调整为明确 conversation 归属：child 局部失败不停止整个 submission，interactive 公开流仅 main；子树停止必须阻止迟到结果提交；已完成旧 turn 的 children 不能影响下一输入。

权限沿父子单向收紧；当前授权仍在创建、调用、发送和结果采用前检查。ask/send 不转移权限。跨树目标拒绝。活动数从持久 conversation 事实计算，代数/目标/材料在原提交边界锁定。

Grow 仅作为机制参照，不复制其 task/actor/IPC 或产品权限系统：`get_task_output` 的事件驱动等待及等待器清理见 `/Users/lordcasser/workspace/projects/grow/crates/codegen/tools/src/implementations/grow_build/task_output/mod.rs:474`、`:526`、`:561`；父级等待工具在原 turn 执行，受可中断 wait 包装见 `/Users/lordcasser/workspace/projects/grow/crates/codegen/shell/src/session/actor/tool/mod.rs:460`。Grow 的 completion notification 在 idle 时会创建 synthetic input 并启动 turn，见 `/Users/lordcasser/workspace/projects/grow/crates/codegen/shell/src/session/actor/notification_drain.rs:1108`、`:1142`、`:1167`，本增量不采用该 auto-start 行为。Grow 的 ask/send 入口和 DirectParent/ActiveChild 路由见 `/Users/lordcasser/workspace/projects/grow/crates/codegen/tools/src/implementations/grow_build/task/interaction.rs:327`、`/Users/lordcasser/workspace/projects/grow/crates/codegen/tools/src/implementations/grow_build/task/coordinator.rs:1313`；问答执行独立 inquiry 请求见 `/Users/lordcasser/workspace/projects/grow/crates/codegen/shell/src/agent/mvp_agent/subagent_coordinator/interaction.rs:338`，因此 ask 有模型成本；send 使用目标消息接纳通路见同文件 `:234`。这些本地源码路径仅记录参照事实，不构成本项目实现或验收证据。
