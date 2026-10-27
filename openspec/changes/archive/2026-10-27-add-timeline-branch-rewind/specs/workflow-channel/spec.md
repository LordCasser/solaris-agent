## MODIFIED Requirements

### Requirement: 程序控制的单次流程

workflow SHALL 每个分支只接纳一次外部输入，由程序决定阶段推进；仅调查需要时创建 conversation，不创建主 conversation，不接纳中途用户输入。初始分支接纳业务正文；通过 timeline-branches 建立的新分支只允许显式接纳引用原输入与安全点的续行，使用全新 requestId 和 submission。requestId 仍在整个 session 内去重。

#### Scenario: 工作流执行中追加输入
- **WHEN** 调用方对已接纳业务输入的同一分支提交不同的新 requestId
- **THEN** 服务拒绝该输入，不将其解释为后续 turn 或新增阶段；原 ID 重试仍按共享幂等规则返回原视图

#### Scenario: 分支续行不复活原结果
- **WHEN** 原 workflow 已收尾，调用方 rewind 后显式接纳新分支的续行
- **THEN** 新 submission 从所选检查点推进，原 submission 的成功、失败或取消状态保持不变；不重新调用 initial 或重写原输入

### Requirement: 父流程读取所属调查的已提交工具事实

服务 SHALL 提供公开 SDK 能力，使父 workflow 按调查引用读取已提交的稳定调用身份、工具身份、已验证参数、结构化结果状态及证据或获准引用。读取 SHALL 绑定所属流程、submission、调查及固定提交边界，不开放任意内部日志树，也不扩大 HTTP 正文。

分支续行 SHALL 仅额外允许读取安全点显式继承的已闭合调查引用，固定其原分支与边界，保留原 submission、turn 和 callRef。继承表示只读依据，不转移原归属，不把它解释成本次新调用；未进入截点闭包的旧后缀或兄弟分支事实仍不得使用。

#### Scenario: 模型声称已调用工具但没有成功事实
- **WHEN** 模型自述已加载材料或执行分析，而该调查没有对应的成功工具回执
- **THEN** 事实投影不提供该成功证明，另一个调查或 submission 的记录不能顶替

#### Scenario: 重启后读取原调查
- **WHEN** 服务重启，获准的父流程读取同一已提交边界
- **THEN** 返回原事实，不触发模型请求、工具执行或隐式恢复

#### Scenario: 读取授权等待期间产生新提交
- **WHEN** 读取已取得记录快照，异步授权期间又有调用收尾
- **THEN** 本页及后续游标仍绑定原快照的提交边界，不以较新提交序号标记旧快照或漏掉边界内事实

#### Scenario: 分支继承调查依据
- **WHEN** 新 submission 的种子明确引用截点内已处理的调查，且当前读取权成立
- **THEN** 按其原身份及固定边界返回事实；截点之后同名 key 的结果不加入，原证据不能顶替新分支后来创建的调查结果
