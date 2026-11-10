# D1–D9 架构裁决(2026-11-10,gpt-6.1-sol 与 grok-4.7 独立研判后交叉确认)

两份独立研判在全部九项上结论一致;下列为实现契约,差异处取更严格者。三语言按同一语义实现,拼写循各自惯例。

## 冻结的跨语言契约

- 错误码:`invalid-configuration`(400,形状/未知字段/重复项/null/未声明选择器/模型-输出组合)、`invalid-branch-id`(400,有 current 时缺或非法 branchId)、`stale-branch`(409)、`forbidden`(403)、`authorization-unavailable`(503)、`loop-stopped`(409)、`model-call-limit`、`tool-call-limit`、`context-budget`。
- GET 配置视图:`{sessionId,commitSeq,branchId?,options,values}`;无 current 分支时**省略** `branchId`(不写 null);无开放配置 → `options:{}, values:{}`。
- `options.knowledge` 为字符串 ID 数组;正文永不返回。
- 停止回执:`{sessionId,status:"stopped",cancelRequested:true}`,无正文。
- 来源字面量:`skill:<id>`。
- `stoppedAt` 仅在已停止时出现。

## D1 配置读取视图

`options` 取当前 binding 的**冻结声明**(指令仅 `{label}`、模型/工具/范围/委派目标原样、knowledge 仅 ID);`values` 取该分支 head 的**显式层**,缺省字段填当前 binding 的宿主默认(rebind 后即新绑定快照)。GET 只读,不写不调度;无输入时只查 session 元数据 read。视图纯派生,不另存公开账。

## D2 PUT configure

Journal 只存**稀疏显式层**;`values:{}` 清空显式层回到当前 binding 默认。校验顺序:形状(未知字段/`null`/重复项/类型/范围/未声明选择器/模型-输出组合)→ `configure` 三态 → 分支(current 必需且一致,否则 `invalid-branch-id` / `stale-branch`)→ 值域与所选模型/材料的**当前**授权 → 提交前锁内复查 head。完整替换、原子提交;同值零追加、零业务工作。不要求 session 空闲;configure 不改 binding。rebind 成功时把显式层清为 `{}`(重置默认选择)。

## D3 接纳边界固定

输入记录在同一接纳批次保存**已解析的 `selection`**(当时默认层 + 显式层的复制),不是指向最新配置的指针。**解析结果为空对象时不写该字段**(未声明 configuration 的 channel 保持旧日志形状;消费侧把缺失视为按既有绑定)。冻结请求只抄已选模型、额度、工具与 `skill:<id>`。恢复按输入自己的 selection 核对,不按当前默认。`commitSeq` 仍是物理序号,不是配置版本。rewind 新分支继承截点 head 的默认层;旧分支输入保留各自 selection。

## D4 skills

仅新 session 初始化扫描一次目录(不跟随符号链接;根目录直接 `SKILL.md` 拒绝),正文写入 binding 私有快照;open/recover 不读盘。输入只存选中 ID,正文从会话快照取。GET/PUT/活动/SSE 永不返回正文。接纳、派发、成果读取与恢复按当前 `read` 检查 `skill:<id>`;PUT 只检查本次选中项。

## D5 blocked 显式续行

`blocked` 不是失败。recover 顺序:先既有收尾(已终态只读 → 已有停止按原因收尾 → 到期按 deadline),再原绑定与来源授权,最后按 kind 续行:generation 重发同一 `requestRef`、只增 attempt、不开 conversation;interactive 续原 turn(不越过 blocked 去 pump 队列);workflow 续原检查点;loop 续活动轮或保持调度受阻。拒绝/不可确认时除到期收尾外零写入;不重置期限与额度。

## D6 loop 停止

首次接纳前 `scope=session` 停止:写 `loop` 记录 `{stoppedAt,rounds:0}`,撤定时器,不造 input/anchor;回执 `{sessionId,status:"stopped",cancelRequested:true}`。此后 submit → 409 `loop-stopped`,不得装表。`current-turn` 无当前轮 → `nothing-to-cancel` 且零写入。与首次接纳同锁竞争:先接纳则进入停止收尾,先停止则不创建轮;停止后任何恢复不得复活。

## D7 输入树额度

声明了的 `maxModelCalls`/`maxToolCalls` 按**外部 submission 整棵树**累计(根、调查、child、ask、摘要);未声明则维持原 conversation 限额。计数从请求与 ToolCall 派生,不建第二本账;检查在冻结/派发提交,不在接纳。超限不冻结不外呼,整棵输入以 `model-call-limit`/`tool-call-limit` 收尾。宿主 turn 上限并行生效;取消不退额;重试与压缩替换不另计。

## D8 委派四项

出生工具上限 = channel 上限 ∩ 目标配置 ∩ 输入冻结选择 ∩ 当时授权,写入 child;之后加宽无效。材料只带显式材料与获准的固定 channel 材料及 `skill:<id>`/工具来源,不复制父历史;创建、send、ask、派发都复查当前 read。send 只投递不改在途 payload;observe 靠已提交消息或终态唤醒。ask 在冻结同一提交扣发送方原额度,`purpose=ask`,归原外部 submission;恢复不重复扣。

## D9 压缩族

本地 `P>=B` 与 endpoint `context-overflow` 走同一压缩机会;已有 `compactionAttempted` 则 `context-budget`,禁止第二次。调查与委派 child 同路,摘要计入 D7 根额度。摘要请求已提交未完成时,recover 续原 summary request(至多两次 attempt、原期限);候选已在而未替换则校验后采用,不重采样。generation 与无 conversation 的直接请求不进此路径。`headroom`/`keepRecent` 可配置仍不做。

## 实施顺序

D1 → D2 → D3 → D4(同一配置/接纳写域,串行);D6 可并行(D 独立写域)。之后 D7、D8(除 ask 扣额)、D9 触发与采用并行;再 D5;最后 D9 中断摘要接入 D5。D5 与 D9 恢复、D7 与 ask 冻结同文件,不得拆开并行。
