## TypeScript
- [x] 按[语言设计](../../../../typescript/docs/architecture.md)扩展原 observe、无环接纳、派发事实与等待指引/创建回执。
- [x] 对抗验证同树目标、自等/祖先/并发/多级环、wait-any、消息和完成登记竞争、单许可、权限、停止/关闭/显式恢复及不重复调用。
- [x] 原生回归、构建和源码外真实 tarball 消费通过。

## Python
- [x] 按[语言设计](../../../../python/docs/architecture.md)复用原 storage/通知与 ToolCall，不引入任务或边账本。
- [x] 验证串行接纳、有效 turn/归属、失败回执、消息/终态解边、单许可、撤权、原期限及关闭重开恢复。
- [x] 原生回归及默认/MCP 的源码外 sdist→wheel 消费通过。

## Rust
- [x] 按[语言设计](../../../../rust/docs/architecture.md)在原 state 边界接纳等待、使用提交通知唤醒。
- [x] 验证并发闭环、隐式 join、登记竞争、lagged 通知、取消/权限/原期限、冷恢复与单许可不耗尽。
- [x] 默认/MCP 回归、examples、fmt 及源码外实际 crate 消费通过；结束清理 target。

## Acceptance
- [x] 共同受控 fixture 对照同树等待、cycle 错误/详情、wait-any、消息/完成唤醒、取消、显式恢复和计数。
- [x] 记录 Grow 研究依据、采用差异及真实模型行为验证边界。
- [x] 三语言实现/失败恢复/实际分发消费均完成后合入根合同、更新矩阵并归档。


## 验收证据（2026-10-29）

TypeScript 全量 370 项、check 及真实 tarball 源码外消费通过；随后 self snapshot 收紧经过定向与最终分发消费复验。Python 全量 473 项、默认/MCP 的实际 sdist→wheel 源码外消费通过。Rust 默认/MCP 全套（含 unit/integration/doctests）、examples、fmt 和实际 crate 源码外 consumer 通过。三个 package consumer 都执行了新的等待路径，而非只验证导入。

[共同 HTTP 检查](../../../../scripts/check-conversation-wait-contract.py) 的 siblings、cycle、chain、self、ancestor、message、foreign、cancel、recovery 共 9 情景三语言输出一致。使用真实本机 HTTP provider，主对话回执取得 child ID，SSE.startedAt 确认真实挂起；A 等待期间不重采样、关闭/SIGKILL 后只读启动不续行、宿主显式恢复沿原 ToolCall。B 未接纳的远端模型调用在崩溃后允许重发，已完成调用与创建不重复。wait 回执对象直接被真实 parser 接纳。

原生覆盖单模型/工具许可、原期限/取消/权限、登记竞争、冷重开 attempt/startedAt 不变、隐式祖先 join、两方/三方环及消息/终态解边。额外共同 delegation 4、workflow 15、configuration 3、activity 8 共 30 组相关回归通过。根与各原生 OpenSpec strict、版本映射和 diff 检查通过；新共同检查已接入 CI，未宣称远端 CI 已运行。

Grow 依据及采用差异见 design.md。本轮未新增 Solaris 的真实模型行为遵循率测量；Grow 单次真实模型场景不外推为 Solaris 或所有模型保证。版本仍为首次正式发布前 0.1.0。
