## ADDED Requirements

### Requirement: Node timeline 版本与提交边界

TypeScript SHALL 以同一 JSONL 批次身份表示业务 head，保存独立 UUID、原 branch 与不可变前驱。Journal SHALL 在原 Promise 提交队列中构造候选，并在完整写入后一起发布记录版本、消息索引与 current。旧可变记录 SHALL 通过共享不可变 AVL root 保留版本，不给每个 head 保存一份完整 Map；既有整 Map 候选与完整校验成本仍按独立 D-J01 债务处理。共同行为见根 [timeline 增量](../../../../../../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/specs/timeline-branches/spec.md)。

#### Scenario: 完整行伪造安全点
- **WHEN** 冷重放发现 point 元数据把活动 turn 或尚未由父级保存的 child 终态标成安全边界
- **THEN** 以与正常追加相同的记录解释拒绝损坏批次，不向公开安全点列表发布该位置

### Requirement: TypeScript 固定历史与稀疏范围投影

TypeScript SHALL 以 History.ref 定位共享平衡分块消息 root 和固定边界。冻结请求保留自己的摘要和 notes；范围查询只读取选中区间，已替代正文中的外部输入、停止说明及具体 prepared/evidence 读取义务使用同版本稀疏引用取得。摘要 SHALL 从原消息的 callRefs 解析调用归属，不从全 conversation 调用顺序切片。索引不另存文件，并在日志重放中增量重建。

#### Scenario: 共享末块后追加及摘要采用
- **WHEN** 分支在同一历史 root 上追加，或没有新增消息却采用另一摘要
- **THEN** 追加只复制索引末端路径；旧冻结请求、消息游标及原采用状态不改变，当前摘要不成为历史前驱

### Requirement: Promise 分支资格和显式续行

TypeScript SHALL 通过 Session.submit 的 branchId/continuation、Session.abort 的 branchId/turnId、Session.safePoints、Session.rewind 与 Session.messages 的 branchId/head 承接共同合同。新 interactive/workflow 接纳和取消必须显式绑定 branchId；原 requestId 重试先找回原输入。授权 await 后 SHALL 在原串行提交闭包复核捕获的 seq 与完整 branch/head；rewind 不创建执行 job。workflow continuation SHALL 新建 submission，复用种子的 parsed/checkpoint/progress，按原 owner 只读接纳种子闭合事实，重新计量新执行预算。

#### Scenario: 授权等待被新提交超越
- **WHEN** rewind 或取消在授权等待期间被另一项接纳或分支切换超越
- **THEN** 原提交返回竞争错误，不把检查结果应用于新分支；幂等回执重试仍重新授权并只返回原结果

### Requirement: Node HTTP 查询按实际固定范围授权

TypeScript 的 openSession SHALL 检查主体及锁定基础来源/model 的 read/cancel 权限，具体工具资源 SHALL 由各查询的固定历史闭包重新检查。HTTP messages、输入/SSE/原 requestId 重试与 rewind 不得先读取 current view 来决定能力或响应状态；current session 查询仍按 current 所需来源授权。

#### Scenario: 较晚工具资源失权但旧输入可读
- **WHEN** 同一分支 prefix 已终结，suffix 工具资源随后失权，调用方请求原 prefix 输入、SSE 或固定 head 消息
- **THEN** SDK 和真实 HTTP 都按 prefix head 交付；suffix 输入及 current session 仍被拒绝，不能由 handle 定位或路由中的前置 view 把 suffix 义务带入 prefix
