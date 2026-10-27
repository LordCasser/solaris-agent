# 纠正复用原对话执行循环

状态：三语言实现、独立对抗复核、共同合同及实际分发包消费已通过，验收记录见 [tasks](tasks.md)。

## Decisions

只处理需要 end 的 workflow／loop 调查中 `stop=stop` 且没有工具调用的完整模型结果。截断、畸形工具协议、模型请求失败不因此获得新的纠正路径。成功 end 的完成提交不变，后面不再采样。

原完整结果继续保存在已有 request 记录。非空正文按原文加入 assistant 历史；空正文不伪造空 assistant 消息。随后追加一条由 SDK 生成的固定 system 反馈：

> Runtime feedback: The investigation is not complete because end was not called. Continue using the existing evidence and call end alone with arguments matching its schema when ready. Do not repeat completed tool calls merely to finish.

反馈只说明 SDK 的完成协议，不包含模型输出、业务字段或外部内容，不扩大授权。它不是新的 submission，也不伪造 ToolCall 或 tool 回执。使用现有 system 消息表达运行时指令，使它不会被输入保留与压缩逻辑误认成新的用户输入；完成义务仍由调查最初锁定的 system 与 end schema 保证。

消费当前模型结果的原子提交追加上述历史并清除当前 request 位置。提交边界重新核对当前 turn/request、执行资格、停止及子调查期限，不能用授权等待前的旧快照覆盖停止。之后回到原调查循环，下一请求照常检查完整上下文、登记模型次数并冻结 payload。没有独立纠正状态机或纠正次数；连续遗漏消耗原 maxModelCalls，工具次数、网络 attempt、期限和压缩机会均不重置。

## Recovery

模型结果已保存、纠正提交尚未完成时，恢复读取原结果构造同一纠正提交；提交已经完成时，由现有 turn/request 位置判断它已被消费，不能重复追加反馈。下一请求已冻结则沿原请求恢复，未冻结才准备一次新请求。已成功工具回执和候选证据保留，不为补齐 end 重新执行原调用。

当前读写权限和来源约束保持原合同。授权未知可阻塞，显式 session 恢复重新检查后继续原位置；期限不会因阻塞暂停。旧终态不改写；新实现不能把已失败的 missing-end-call 会话直接恢复为运行。

对抗审查发现，原授权辅助检查只看父输入期限。若等待授权期间较早的调查期限已到，而回调返回拒绝或未知，会在纠正提交前先形成撤权失败或 blocked。实现须在取回已保存模型结果及纠正采用的授权前后纳入实际所属调查/请求期限，先决定 deadline；只有检查提交锁内期限不足以覆盖这条路径。

子期限只约束仍未完成的调查。调查已成功、父流程尚未保存采用检查点时，恢复读取原成功候选；不能因为恢复时已经跨过子期限而撤销原成功。父流程本身的期限、停止和当前授权仍需满足。

运行时不能用工具名对业务去重。纠正过程中若模型主动提交一个新工具调用，仍经过原参数、当前权限及工具业务校验；SDK 只保证不会因自身纠正/恢复重放已经提交的同一次调用。

## Language Implementation

三语言分别复用已有提交所有者、消息记录和执行循环，具体机制写入 [TypeScript](../../../../typescript/docs/architecture.md)、[Python](../../../../python/docs/architecture.md)、[Rust](../../../../rust/docs/architecture.md)。共同层不要求相同内部辅助函数或日志编码，不增加内部格式兼容层。

## Validation

共同模型脚本比较原文与反馈进入下一 payload 的顺序、modelCalls、toolExecutions、候选及工具事实。覆盖文本后首次交接再 end、交接成功后文本再 end、连续/空正文、原调用额度耗尽及正常 stop 夹工具的拒绝。

各语言另验证模型结果、纠正提交和下一冻结请求三个持久边界，取消、撤权、授权未知、关闭与较早子期限的竞争，以及纠正历史参与阻塞压缩。loop 继承；generation、interactive 和直接 request 不改变完成方式。实际 tarball、wheel 和 crate 在源码目录外消费；受控 fixture 不算真实 provider 或业务 MCP 联调。
