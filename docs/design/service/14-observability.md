# 14. 执行记录

当前公开读取由 session activity/events、tool facts、reasoning blocks、usage、context budget 和 response 资源组成；统计查询见[第 13 章](13-reports.md)。当前没有完整 transcript 导出 API。运行日志由宿主接线；TypeScript/Python提供可选log回调，Rust当前没有相同的ServerOptions字段。SDK不默认写stdout，也不保证所有执行字段。

## 14.1 Transcript：已提交的执行事实

完整 transcript 是未来的诊断读取视图，不是当前公开 API。当前 API 按原 requestRef、conversation、callRef 提供受权限检查的有限事实快照：activity/events 展示调用活动，tool facts 读取工具参数/证据，reasoning 与 response 读取已提交响应块，usage/context 读取预算及计量。它们不组合成完整的原始输入、模型请求、计划、压缩、授权与失败轨迹，也不提供全文导出。

未来若提供完整 transcript，trajectory 可继续表示同一份工作轨迹，不另建第二套事实对象。完整 transcript 仍不等于公开 messages 或模型有效上下文。工具证据、模型投影与公开展示的关系见第 1.9 节；模型没有返回的内部推理不补采，逐 token 历史不在当前范围。feedback 分析也尚未交付。

未来完整轨迹读取须具有诊断用途授权，并检查 session、子对话、材料和附件的当前读取范围；owner 能读取公开 messages 不等于可以读取全部内部记录。只允许部分材料时须标注不完整，不借管理员身份补读。当前实现仅提供上述逐类公开读取资源，不存在 transcript reader/export API。

读取沿用[第 4.3 节](../runtime/04-storage.md#43-提交格式与写入顺序)的只读边界。固定来源提交序号后再准备材料，交付前按第 1.5 节复核正文及来源范围；无权读取或授权无法确认的整项正文不交付，局部视图按前述规则标记不全。附件缺失或损坏不以 log 补齐。

这里的“完整”仅指已提交记录及其引用完整，不保证保存崩溃前未落盘的输出或远端未知副作用。工具结果未知仍按原工具动作再次执行条件处理，不能通过运行日志补成成功。输入接纳前的请求也不属于已接纳工作的 transcript。

## 14.2 Log：关键节点的运行问题

TypeScript/Python的可选log回调只交付有限固定字段，如code、channel和sessionId；具体触发点及原生选项以语言文档为准。Rust宿主可记录公开调用返回的错误，不能据此声称core提供同名日志hook。没有默认stdout sink、全节点事件总线或可靠日志补发协议。

宿主负责日志输出、轮转及访问控制。需要诊断关联时使用实际公开的已有身份，不为没有conversation/turn的generation请求伪造ID，也不直接序列化exception、供应商响应、密钥、参数或正文。公开activity、错误details和facts属于各自授权资源，写入运维日志前仍须明确目的与范围。

日志不参与恢复或 token 汇总；可选log回调处理失败不改变已提交业务，JSONL 写入失败仍按第 4.3 节停止 session。session 读取权限不自动赋予宿主日志系统访问权；日志系统的访问与保留由宿主控制。接纳前被拒的请求尚无 session 事实，不应伪造 session 或业务输入。当前不要求遥测 SDK、链路追踪服务或时序数据库。

## 14.3 验收

| 条件 | 预期 |
|---|---|
| owner 能读公开消息，但没有内部材料读取授权 | 不因此开放完整 transcript，按实际用途和材料范围检查 |
| 冷读取遇到未完成尾行或损坏记录 | 只读完整提交；损坏报错，不修复、不启动执行 |
| session 执行被 blocked，但已有历史成功结果 | 仍可授权读取原结果，不重新执行 |
| 材料准备后撤权或附件缺失 | 不交付越权正文，不用 log 补出缺失轨迹 |
| SDK 异常 message 含正文或凭证 | 只输出选定字段和规范化错误码 |
| 接纳前拒绝、磁盘写入失败、远端结果未知 | log 用于诊断，不伪造已提交轨迹或业务成功 |
| 日志输出失败、无日志采集服务 | 不影响已提交业务；JSONL 写入失败仍停止 session |

当前未实现完整 transcript/export、日志查询 API 或链路追踪平台。逐类公开读取的验收以 session-service 与 tool-conversations 规格为准；未来完整轨迹能力须单独定义授权与投影范围。
