# PRD：从安全边界重新推进

状态：2026-10-27 三语言实现、对抗审查及共同验收完成，[add-timeline-branch-rewind](../../openspec/changes/archive/2026-10-27-add-timeline-branch-rewind/proposal.md) 已归档。当前合同见 [timeline-branches](../../openspec/specs/timeline-branches/spec.md)。

调查已经到 A4，调用方发现 A3 之后的方向需要重选。原来的输入、证据和结果仍有审计价值，因此 rewind 在原 timeline 中从 A3 分出新分支，保留 A4。页面和后续执行选用新分支，不删除旧记录。

| 编号 | 要求与验收方向 |
|---|---|
| R-01 | 同一 session 保存所有分支；rewind 原子冻结当前分支、从指定安全点创建并选中新分支。共享前缀只引用一次，旧分支可按原身份读取 |
| R-02 | 安全点来自完整持久提交。父 workflow 已处理子调查结果并保存 checkpoint，相关工具和子工作全部收尾；不以单个 child end 或时间戳拼接父子状态 |
| R-03 | 切换前当前分支必须收尾。分叉只准备历史与程序状态；interactive 等新输入，workflow 显式接纳新的续行 submission，旧终态不复活 |
| R-04 | 模型请求、摘要、工具事实、历史分页和观察绑定分支及固定边界。压缩只改变模型上下文投影，不剪断历史链或改写原消息；新分支不能读入截点之后的旧回答或结果，当前授权仍覆盖继承来源 |
| R-05 | rewind 幂等，持久提交后才发布当前分支。并发操作和崩溃不会产生半个切换；旧回调不能写入冻结分支或当前分支 |
| R-06 | 三语言 SDK 与 HTTP 对外语义一致。工具外部副作用和真实用量不回滚，原终态按原 ID 查询，受控失败验证与真实联调分开记录 |

首个实现范围为 interactive 与 workflow。generation 没有需要沿用的对话或流程检查点；loop 同时涉及调度和长期停止状态，另立增量评估，本 change 明确拒绝其 rewind。不建立通用 resume、后台 agent、分支合并或文件撤销。

本能力沿用 C-02/C-03 的持久接纳与幂等、C-06 的停止、C-08 的实际用量，扩展 I-01/I-02 的历史与观察以及 W-02 至 W-05 的事实、检查点和摘要。W-07受监督委派和W-08的ask/send后来已独立交付；工具批次并行/后台机制仍未实现，timeline本身不授予这些能力。具体架构见 [timeline 分支](../design/runtime/16-timeline-branches.md)。
