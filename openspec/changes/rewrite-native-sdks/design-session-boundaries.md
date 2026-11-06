# Session 协调职责拆分

第一增量已于2026-11-05完成实现与验收；下文描述当前职责边界，验证与三模型审查记录见[任务台账](tasks.md#d-a-第一增量python-取消事务职责拆分2026-11-05已验收)。

本文件落实 [D-a 的触发条件](design-async-boundaries.md#裁决-5session-拆分拆成两件事分别定时机)。S3 后 Python `session/session.py` 已超过 1100 行，普通接纳、分支 History 与 continuation 已有独立模块，取消与组合打断仍占据一段连贯的事务协调逻辑。本轮先处理这一个职责；不同时拆 driver、恢复、终态或三种执行循环。

## 当前链路与问题

Python 的 `Session.cancel` 与 `Session.interrupt_and_send` 共用目标解析、停止批 staging、append 后镜像以及有界收尾。interactive、workflow/loop 已各有业务组批函数；Session 另持有 `_inputs`、`_turns`、`_submissions`、`_active`、`_stop` 与任务生命周期。S2/S3 的测试已验证原子停止、组合接纳、分支绑定、旧 ID 当前授权和迟到结果处置。

问题在于同一文件还同时解释恢复、驱动任务、材料授权、模型 attempt 和读取入口。新的执行协调继续堆在这里，会让一次取消的最终提交边界淹没在生命周期代码中。仅因文件长而切成固定行数片段不能解决这个问题；按取消事务的调用链拆分，才能保留同一份状态并看清副作用顺序。

## 第一增量：Python 取消事务

新增语言内部模块 `session/stop.py`，负责取消和组合打断的事务协调：

- 规范化 scope/queue，定位会话级或精确主 turn 目标，读取已终态的原回执。
- 捕获分支、按原顺序调用当前 cancel/read 权、接纳校验及最终 current 复核。
- 调用已有 interactive/workflow 组批函数，合并同一次 interrupt 的新输入与停止事实。
- 经原 `Session.append` 提交并沿原 `apply_batch` 更新投影；保留组合入口 append 后、mirror 前登记新句柄的必要顺序。
- 请求原 Session 的有界停止收尾；不拥有第二份任务、队列、停止或恢复状态。

`Session.cancel` 与 `Session.interrupt_and_send` 保留公开签名，转交本模块。已仅由取消使用的私有目标、组批和镜像函数随职责移动；不为了兼容内部名称留下空转包装。

驱动生命周期仍由 Session 持有，包括 `_settle_stop`、`stop_wait`/固定宽限、`record_stop_unknown`、`when_idle` 与 `close`。`stop.py` 通过传入的既有 Session 使用这些方法，不反向导入 Session 类、不新增 controller、Protocol、状态容器或回调端口。这样现有 close 和等待边界继续使用同一期限规则；测试对固定宽限的必要注入位置也不变。

interactive/workflow 的业务组批、delegation 子树闭合、branch_control 分支资格及 admission 身份查找继续由原模块负责。stop 模块组织一次事务，不接管这些规则，也不新增完整记录校验或材料授权层。

## 必须保留的约束

- 有效旧 requestId 先于本次非法新参数；组合入口每次 cancel 在先、read 在后，重试不停止另一 turn。
- 新目标在宿主授权前捕获 branch，最终追加前仍复核同一个 current；匹配已终态精确 turn 的原回执例外保持。
- 接纳与停止同批追加；验证、容量或真实 Journal 拒写时零新事实、零新句柄、零停止。
- mirror 次序、子树级联、停止优先及恢复读到的事实不变；stop-unknown 记账在队首推进之前。
- 空闲退化、preserve/discard、loop 当前轮/未来触发、workflow 调查闭合及全部错误优先级保持。
- 不改变公共 API、共同 schema、JSONL 或包版本；不增加兼容路径和假想防护。

## 验收与停止点

这是行为保持的跨模块调整。先以现有 S1/S2、分支取消/打断、组合拒写、输入身份及停止宽限回归建立基线，移动后运行同一批用例。既有断言不得为重构放宽；需要改变行为时先作为独立发现交回架构裁决。父代检查实际搬移、最终 import 和调用链，以及是否出现新状态所有者、循环依赖或重复规则；随后以 Python 全量回归作为该职责拆分的集成门禁。

第一增量验收完成后再评估剩余 Session 中的下一项连贯职责。Rust 已有 `session/stop.rs`，TS 的 interactive 停止链也已归 `InteractiveSession`，不为三语言目录一致而复制本次切法。D4 记录形状归属和 S4 闭合派生继续各自按消费者实施，D-b 循环合并仍服从原触发条件。
