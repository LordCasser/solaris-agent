# F8.5 投递层与控制层分离(三语言合同)

用户裁决:根 spec 可变更;采纳"动作与上下文行为分层"。**本文件是接口合同,三语言实现须对齐**(形态参照 design-f5-tools.md 的成功经验)。

## 一、要解决的问题

人的输入(`session.submit`)与机器输入(`delegation/message.send`)各自实现了一套投递机制:定位目标 → 授权 → 持久接纳 → 登记待消费 → 唤醒决定。两套代码、两个 claim 边界、两种崩溃语义。F9(rewind/continuation)将引入第三条路径("在已选分支接纳 continuation"),不先统一则三分裂固化。

## 二、两个正交层(核心设计)

```
Execution Control(动作)   cancel / resume / 停止决定 —— 决定当前工作继续、取消、等停稳
        │  (正交,互不隐含)
Message Delivery(上下文)  deliver(target, wakeup) —— 决定新内容进当前 turn 的下一 step,还是排到下一 turn
        │
History Layer             不可变日志 + timeline 分支(context 按冻结 head 投影)
```

关键取舍(采纳 Harness 并加强):**外部内容不直接改动正在执行的推理栈**;一律经持久投递登记,在明确的状态边界重新进入执行循环。我们的 Execution Control 比 Harness 强——cancel 是**持久停止决定**(F3 停止优先),不只是 abort signal。

## 三、统一投递操作(共享机制)

`deliver(...)` 五段,两条现有路径与 F9 continuation 全部走它:

| 段 | 职责 | 失败语义 |
|---|---|---|
| 1 定位 | 解析目标:conversation + target turn(`next-turn` = 排队等下一 turn;`next-step` = 当前 turn 下一 step 边界) | 目标不存在/已终态 → 结构化错误 |
| 2 授权 | 按 target 类型的动作检查(见下) | false→拒绝;unknown→blocked 检查点 |
| 3 接纳 | 持久事实落盘(**同批**写记录 + 待消费登记) | 写失败 → 整个投递失败,不留半状态 |
| 4 唤醒 | wakeup=true → 请求推进(启动/续 turn);false → 只登记,接收方在安全边界自行 claim | 唤醒不是接纳的一部分:接纳成功即事实成立 |
| 5 claim | 接收方在安全边界取确定集合 → 追加历史 + **同批**标记 consumed | 崩溃在"接纳后消费前"→ 续消费;"消费后采样前"→ 不重复追加 |

## 四、统一机制、两种持久事实(不合并记录)

| | `input:<requestId>`(人的输入) | `inbox:<messageId>`(机器投递) |
|---|---|---|
| 身份 | 外部 requestId,幂等键 | 内部 messageId |
| target | `next-turn`(启动/排队新工作) | `next-step`(补充当前 turn 材料) |
| 授权动作 | create / execute | read(材料来源) |
| 可见性 | **公开资源**:进 view/activity/messages | 内部事实:不进公开投影 |
| wakeup | true | false(F7 语义保持) |
| claim 边界 | turn 启动时 | 模型/工具批次闭合边界 |

**为什么不合并**:两者身份语义、授权动作、可见性本质不同。合成一种记录会破坏"外部输入是业务事实、内部投递是协调材料"的区分——而这条区分正是 F01/F02 那批缺陷(归属解析混乱)的教训来源。统一的是**机制**(五段流程 + claim 语义),不是**记录形态**。

## 五、控制层:取消的组合语义拆开(F8.5b)

F4 现状只有一种组合("取消当前 turn + 同批丢弃全部排队"),不可表达"保留排队"与"新任务插队"。拆为三个独立参数:

| 参数 | 取值 | 语义 |
|---|---|---|
| `scope` | `current-turn` / `session` | 取消当前 turn(排队保留)还是整个 session(含未来触发,loop 用) |
| `queue` | `preserve` / `discard` | 排队输入保留待后续 turn,还是同批 discarded |
| 新输入位置 | 经 deliver(target=next-turn) 独立表达 | 是否插到队首由投递层决定,不由 cancel 决定 |

**事务化"打断并发送"**:cancel + deliver 非原子是真实风险(我们的 cancel 提交后不可回退,若后续投递失败,用户得到"取消了但新指令没进去")。提供组合入口:**先验证+接纳新内容,再发停止决定,同一提交边界完成**;幂等(同 requestId 重放返回原结果)。失败则整体不生效。

## 六、根 spec 变更清单(F8.5 需同步)

| spec | 变更 |
|---|---|
| `session-service` | 新增"投递与控制分层"要求:外部内容经持久投递登记在状态边界进入执行,不直接改动在执行的推理;cancel 的 scope/queue 参数语义;事务化打断并发送的幂等与失败原子性 |
| `interactive-channel` | `capabilities.steer` 仍为 false(见七);但明确 followUp=deliver(next-turn,wakeup)、排队处置参数 |
| `conversation-delegation` | send=deliver(next-step,wakeup=false);claim 的持久 consumed 标记与崩溃续消费(现已隐含,显式化) |
| `timeline-branches` | continuation 复用同一投递层(F9 不新建路径) |
| 三语言 `native-runtime` | 投递层为内部机制,`deliver` 不是公开 API;公开面仍只有 submit/cancel 等 |

## 七、YAGNI 边界(明确不做)

- **不开放 `steer()`/`inject()` 为公开 API**:`capabilities.steer=false` 保持;`target=next-step + wakeup=true`(steer 语义)在内部机制上存在(send 已是 next-step),但不暴露给宿主,直到独立设计打断语义/幂等/终态竞争并走根合同。
- **不建通用 inject 外部入口**(arch_example inject.md 明言"通用 inject 没有现行外部输入模式")。
- **不新增 Task/Run/统一消息实体**:两种记录形态保持,投递层是共享函数不是新记录类型。

## 八、任务拆分(每项一个 subagent,单模块)

| # | 任务 | 模块 | 依赖 |
|---|---|---|---|
| F8.5a-1 | Python:抽出 `core/conversation/inbox.py` 统一投递五段;`session.submit` 与 `delegation/message.send` 改为调用它;claim 语义统一(持久 consumed 标记、崩溃续消费) | python core/conversation + session + delegation/message | 无 |
| F8.5a-2 | TS:同上(`core/conversation/inbox.ts`) | typescript 同族 | 参照 a-1 |
| F8.5a-3 | Rust:同上(`core/conversation/inbox.rs`) | rust 同族 | 参照 a-1 |
| F8.5b-1 | 根 spec 变更(session-service/interactive/delegation/timeline 条款) + 三语言 native-runtime | openspec/ | a 完成 |
| F8.5b-2..4 | 三语言:cancel 的 scope/queue 参数 + 事务化打断并发送入口 | 各语言 session/ | b-1 |
| F8.5c | 三语言:rewind/continuation 复用投递层(**并入 F9**,不单独派) | — | F9 |

纪律:a-1 先做并作为 b/c 的行为基准(与 F5 用 Python 领跑同法);每任务 ≤3 文件、测试写新文件、开发期不跑全量(父任务统一跑)。
