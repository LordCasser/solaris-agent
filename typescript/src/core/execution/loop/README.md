# execution/loop：按固定时间点生成的 workflow 轮次

loop 是四类执行策略的第四种：session 只接纳**一个**固定外部输入，之后由服务在每个固定时间点生成新一轮，每轮都作为独立输入走 [workflow](../workflow/README.md) 的检查点 / 调查 / 直接请求。本模块只说明 loop 相对 workflow 的那一层：轮次的调度归属与轮内隔离；轮内推进完全复用 workflow 策略。

## 架构位置与职责边界

时间点算术与调度记录形状归 [records](../../../records/README.md) 的 [loop.ts](../../../records/loop.ts)；
- 「哪一轮正在跑、下一时点在哪、是否为某一轮提交终态」归 [session](../../../session/README.md) 的 [loop.ts](../../../session/loop.ts)；
- 本目录的 [run.ts](run.ts) 只是把一轮交给 workflow 驱动。因此：

- **一轮 = 一个 workflow 输入**。loop 不新建执行策略、不加轮内循环、不引入长期 turn 或通用 task/run；单轮期限与额度有限。
- **调度不持有运行态**。进程内定时器由已提交的调度记录派生（[session/loop.ts](../../../session/loop.ts) 的 `apply`/`rearm`），运行中、已停止、已阻塞三种状态都不装定时器；重启后 `recover()` 依调度与当前时间重算重装。
- **轮间不继承**。每轮都重新跑 channel 的 `initial(content)` 得到空 `saved`/`requests`/`investigations`，调查 conversation 记录键带本轮 scope（`conversation:investigation:r<轮序>:<key>`），因此同名 stable key 不命中前一轮结果，旧历史也不进入模型请求。
- **时间点只前进**。`nextAfter` 严格晚于给定瞬时，`later` 只允许 `nextAt` 前移；`passedPoint` 用于迟到唤醒（取最近已到点），空闲恢复用同样算术跳过所有已到点。

## 当前能力

### **首轮**：

- 首次外部 `submit` 同批提交「本轮 input（`source:"external"`、`scheduledAt`、`round:1`）+ `workflow` 首检查点（`round`/`schedule` 随记录保存）+ 调度记录 `{anchorAt, intervalMs, nextAt, active, rounds, first}`」，提交后立即执行、不经定时器。
- 锚点与首轮 `scheduledAt` 都是首次接纳瞬时，首轮 `nextAt` 为锚点加一个 interval。

### **后续轮**：

- 定时回调只承认已经到点的时间点：`nextAt` 未到则重新装定时器（时钟后调不提前接纳）；
- 已到点则取 `passedPoint(now)` 与 `nextAt` 中较晚者——跨过多个点时只取最近一个，不排队补跑。
- 接纳批次含本轮 input（`source:"schedule"`、`scheduledAt=时点`、`round=上一轮+1`）、本轮首检查点、以及 `admitted(...)` 推进后的调度；
- `requestId` 为 `"loop-" + 时点毫秒`，因此同一时间点最多接纳一次，外部提交也不能占用保留前缀（`invalid-request-id`）。

**轮收尾**：轮的终态批次同时携带调度修订——`settled` 清空 `active` 并把 `nextAt` 推进到**严格晚于收尾瞬时**的第一个固定点（10:00 起、1h、11:20 收尾 → 12:00，不补 11:00、不改 12:20）；`blocked` 保留检查点并记阻塞原因、不装定时器。

### **单轮失败**：

- 普通模型错误、校验失败、调查 `model-limit`/`tool-limit`、到期都只让**本轮**失败，收尾后按固定节拍等下一个时点，不就地重试、不重置本轮预算。
- 轮内 `initial` 失败或 `execute` 授权不明发生在接纳前，不产生半初始化轮次，而是把调度标为 `blocked`（`invalid-input`/`authorization-unavailable`），定时回调不自行重试。

### **停止**：

- `cancel()` 在同一批次写停止决定、本轮 cancelled 终态、本轮调查/未回执调用的收束**与调度 `stopped` 修订**；
- 等待中的 loop 没有未收尾轮，只写调度停止。
- 首次接纳前的 `scope=session` 只写 `{stoppedAt, rounds:0}` 并回会话回执，不造轮次。
- 这些情况都撤销定时器，之后跨过任何时点都不再产生新轮；
- 已停止后再 submit 为 `loop-stopped`。

### **恢复**：

- `recover()` 先按「被打断的那一轮自己的记录」续行原轮（不重新 `initial`、不重新接纳同一时点、沿用原 deadline/额度/已保存请求与证据）；
- 没有被打断的轮时按调度状态与当前时间重算：`nextAt` 仍在未来则只重装定时器，已过去则提交 `settled` 把 `nextAt` 推到未来并重新装表。
- 被恢复收尾判为终态的那一轮（保存的停止决定或已到期）只落盘调度修订、不装定时器——收尾在任何授权裁决下执行，装表属 `execute` 门后 resume 的续行语义，deny 后下一时点零派发。
- 重复 `recover()` 不改变正常等待，也不重复注册唤醒。

### **期限与额度**：

- `limits.timeoutMs` 从**本轮接纳**起算，持久在本轮 input 的 `deadlineAt`；
- 派发前、每阶段提交前（`ctx.save`/`ctx.finish`）与每次调查轮前都复查，过期即本轮 `failed/deadline`。
- `limits.maxModelCalls` 由 [treeQuota](../treeQuota.ts) 的 `takeModelCall` 按原 submission 与本轮 scoped conversationKey 计本对话 answer、summary 与 ask 的持久 attempts（pending/stop-unknown 也收费），每轮冻结前、每次派发前与每次 summary attempt 前复查；
- `limits.maxToolCalls` 累计这些 answer turns 与当前 turn 的 call 记录，排除 ask、child、其他 key 与其他 input。
- 超出使本轮 `failed/model-limit`|`tool-limit`，恢复重建 turn 不刷新额度，完成候选按原 key 复用。

### **视图**：

- `session.view()` 增加 `loop` 段 `{status, active, rounds, anchorAt, intervalMs, nextAt, stoppedAt?, blocked?}`，`status` 为 `running`/`waiting`/`stopped`/`blocked`；
- `active` 表示是否仍有本轮未收尾工作。
- 首次接纳前停止省略锚点与时点，只留 `{status:'stopped', active:null, rounds:0, stoppedAt}`。
- 该段不含轮内正文，轮次结果仍经 `Submission.wait()` 取。

**委派**：channel 声明的 `delegation` 与 workflow 同形同校验；轮内调查是委派树的第 0 代根，可创建/观察/等待/取消 child，取消与收尾随本轮终态批次级联。

## 已知偏离（相对 Python F8）

- **时段内被打断的工具调用**：本实现按 F5 的单批原子提交语义，停止时本批 call 记录与回执都尚未提交，因此日志里没有该 call 的 `failed/cancelled` 记录（配对不破损）；Python 先持久 `running`，取消后再闭合为 `failed/cancelled`。
- **恢复不续等**：与 [workflow](../workflow/README.md) 一致，被打断轮内的调查连同委派子树以 `result-unknown`/`cancelled` 收尾后，本轮 `advance` 从最后 revision 重新续行——若宿主用同一 stable key 重新 `investigate`，会重建调查而不是续等原等待。
- 活动轮的 blocked 由显式 `recover()` 从原检查点续行。没有活动轮的调度级 blocked 保持 blocked,不装表、不重试;查询、取消或停止后新建仍然可以。
- 观察面（watch/activity/facts/usage）与其他 kind 共用 Session 入口；loop 完成百分比不存在。`schedule` 只提供本轮 `scheduledAt`/`source`/`deadlineAt`，不提供程序确定的总轮数。

## 文件

- `run.ts` — `runLoop`：把一轮原样交给 `runWorkflow`；轮内不持有定时器，也不在轮内重试，调度推进由轮终态批次携带。

上一级：[execution](../README.md) · [TypeScript README](../../../../README.md) · 共同合同：[loop-channel](../../../../../openspec/specs/loop-channel/spec.md)