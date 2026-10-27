# 在安全边界分叉 timeline

## Why

调查已经执行到 A4，调用方希望回到 A3 重新推进，同时保留 A4 的证据、用量和结果。直接截短消息或恢复旧 checkpoint 不够：旧冻结请求可能引用原历史，子调查可能已经完成但尚未被父流程采用，外部工具的动作也不会随本地状态回退。

本 change 依据用户 2026-10-27 确认的方向：以 Grow 的持久 timeline 与 surface 分离为骨架，rewind 选择安全边界、冻结当前分支，并在同一个 session timeline 文件中建立新分支。需求编号见新增的 [R-01 至 R-06](../../../../docs/prd/timeline-rewind.md)，依赖 C-02/C-03/C-06/C-08、I-01/I-02、W-02/W-03/W-04/W-05。

前置为已归档的 [add-interactive-channel](../2026-10-23-add-interactive-channel/proposal.md)、[add-blocking-compaction](../2026-10-26-add-blocking-compaction/proposal.md)、[add-committed-tool-facts](../2026-10-26-add-committed-tool-facts/proposal.md)、[correct-missing-workflow-end](../2026-10-27-correct-missing-workflow-end/proposal.md)。设计阶段之后按用户要求完成三语言并行实现；全部实现、独立对抗验收与包消费通过后归档。

## What Changes

- 增加安全点查询和幂等 rewind：旧分支冻结，新分支继承截点内的历史与程序状态；切换不启动模型或工具。
- 同一 timeline 保留全部分支。当前分支标记选择 surface；原消息、工具事实、输入终态和用量保留原身份。
- 区分不可变提交路径与模型上下文投影。压缩只替换所选 conversation 的闭合原始消息范围，不删除历史节点或改变前驱；冻结请求、连续压缩及分叉使用同一路径身份解释范围。
- 热态历史读取通过不可变版本和可重建的共享序列索引定位，避免每次重放完整分支；保留输入、具体来源授权和冷启动完整校验不因索引优化省略。
- 安全点按完整提交及父子收尾计算。子调查结束但父级尚未保存采用结果时，不提供该位置作为 workflow 安全点。
- interactive 从所选历史接纳新 turn；workflow 显式接纳新的续行 submission，引用原输入和检查点，不复活旧 submission。
- SDK 与 HTTP 使用同一接纳和提交路径；历史分页、冻结请求、工具事实与摘要绑定分支和固定边界。

## Capabilities

### New Capabilities

- `timeline-branches`：安全点、分叉、分支投影、显式续行、并发控制及失败恢复。

### Modified Capabilities

- `workflow-channel`：单次输入名额按分支隔离；允许显式继承截点内已闭合调查事实，保持原归属。
- `interactive-channel`：主对话沿当前分支推进，历史分页和快照绑定分支边界。

## Impact

新增公开控制操作及分支定位字段；workflow 的单次输入约束由 session 细化到分支。requestId 仍在整个 session 内去重。持久记录需要区分原事实身份、逻辑分支路径与物理提交顺序，不能只给现有记录加一个 branchId 过滤器。

首次正式发布前仍为整体、包与 schema 的 `0.1.0`。三语言验收完成后登记 `timeline-branches@0.1.0`。本次调整内部日志格式，不建设历史格式兼容层；已有数据卷须离线保留，不能用新运行时静默改写旧日志，具体边界见三语言实现记录。

首个实现范围是 interactive 与 workflow。generation、loop 返回未支持；不回退定时调度，不恢复 stopped loop。不新增通用 conversation resume、task/step、递归或后台委派、工具副作用补偿、文件撤销、跨 session 分叉、分支合并、分支删除或旧分支重新激活。想沿旧分支继续时，从其安全点再建一个新分支。
