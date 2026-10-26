## Context

沿用 [第 2 章](../../../../docs/design/service/02-api.md) 的输入与 SSE 合同、[第 5 章](../../../../docs/design/runtime/05-conversations.md) 的 turn 处理。P2 初始能力只含 followUp 和队列；steer/interrupt 作为后续增量单独实现。

## Goals / Non-Goals

支持多轮调查、忙时排队、正文流及网页刷新。继续用 P1 的工具、模型预算和收尾；W-05 未实现时超预算明确失败并保留历史。不构建另一套 chat runtime，不为尚未启用的控制能力预建路由或状态。

## Decisions

1. session 初始化时创建唯一主 conversation。空闲接纳输入后，同批创建 turn 并纳入输入；忙时仅保存 queued。前一 turn 成功且收尾后才取队首，失败/取消决定与未纳入项 discarded 同批保存。
2. 每条输入独立保存身份、期限及投递，结果由所属 turn 保存。新 turn 按[第 15.1 节](../../../../docs/design/runtime/15-context.md#151-请求组装)投影主对话的有效历史并追加本次输入，实际发送前检查来源权限与完整预算；不从前端回传文本或过滤后的公开历史重建请求。暂不允许外部输入加入已活动 turn，也不支持通信 send；后续增量再引入 pending 与共享回答。队列为空时保持空闲，不自行调用模型。
3. SDK 使用 session.submit/watch/abort；HTTP 复用 inputs/events，并增加主对话 messages。三类 channel 的 SSE data 都使用 SDK 的事件对象，输入状态放在 input 字段，避免按 channel 改变封装。能力明确 queue/textStream 可用，steer/interrupt/manualCompact 不可用；配置或请求试图启用未实现功能时拒绝。
4. SSE 注册固定 snapshot.commitSeq，持久事件与 delta 按连接顺序交付，partial 明确为正文或 null。正文持久保存或请求失效时清空临时显示。慢连接溢出断流，不阻塞业务提交。
5. messages 从原日志投影，按快照边界固定分页。客户端按 messageId 合并、日志位置排序；commitSeq 不作为“此前消息已全部收到”的证明。选定一个 included 输入驱动正文，排队输入进入处理和切换 turn 后重新取快照、补历史。

实现使用 `defineInteractiveChannel({conversation, tools, limits, ...})`，默认队列上限 16。输入只接受非空字符串，回答保存为文本；没有另加 workflow 程序、业务输出 schema 或独立客户端包。主 conversation 在 session 创建时保存，空闲时没有 turn。下一条输入纳入时，同批保存前一 turn 的终态、更新主对话并绑定新输入；请求记录明确关联所属 turn，工具仍按原执行门串行处理。

公共消息保存稳定 ID、turnId 和 `{commitSeq, index}` 位置。正文由主对话记录投影，固定材料和内部状态指令不作为公开消息；工具公开回执只说明响应已保存，不直接公开参数或证据。所有已保存证据仍保守地参与整个 session 的当前读取检查。历史分页的 cursor 固定 session、提交边界和位置，不提供读取授权。

重连不补发旧 delta。snapshot 带当前 partial 或 null，模型请求重试清空上一 attempt 的临时正文；正文被采用时先交付持久 message，再交付 partial 为 null 的状态。模型与工具循环继续使用原检查点，不从公开消息或客户端回传文本重建请求。具体 SDK 和 HTTP 字段见[开发文档](../../../../typescript/docs/development.md#交互式对话)。

## Failure and Recovery

输入队列从持久事实恢复，不重复纳入或重新解释正文。单项到期只丢弃该项；主 turn 停止按原合同丢弃尚未纳入的后续输入，包括预算失败。模型 partial 不写入恢复检查点，重启后从持久消息和请求状态继续。已完成 turn 不被迟到旧连接或取消重试覆盖。

## Risks / Trade-offs

客户端需要区分输入状态与对话正文；仅订阅一条排队输入不能覆盖前一 turn 的全部消息。实现必须测试分页、重连、终态与下一 turn 启动的交错。最小测试页面只是验收工具，不形成尚未确认的 UI/快捷键合同。
