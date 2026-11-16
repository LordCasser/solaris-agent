# Session reads：授权范围内的纯投影

## 职责

- `read/` 将当前主体可读的持久事实投影为 session、输入、消息、响应、预算、工具事实、用量和安全点视图。
- 它不触发 `resume`、模型调用、工具调用或日志修复。
- 一个查询先固定 Journal 的 records/commitSeq，按固定 head、branch、requestRef 或 investigationRef 解析范围，再检查当前读取权。
- 涉及正文或来源材料时还须逐项确认来源读取权。
- 授权等待期间若有新提交，本次结果仍来自旧快照。
- 交付前撤权则拒绝交付，不把原业务结果改成失败。

## 当前实现对照

- 当前 Python 查询入口集中在 [`core/session/_queries.py`](../../../python/src/solaris_agent/core/session/_queries.py)。
- 消息/分支读取依赖 [`core/storage/timeline.py`](../../../python/src/solaris_agent/core/storage/timeline.py)。
- 工具事实与值分片在 [`core/surface/facts.py`](../../../python/src/solaris_agent/core/projection/facts.py)。
- usage 在 [`core/surface/usage.py`](../../../python/src/solaris_agent/core/projection/usage.py)。
- 这些源码是当前实现；本目录的小文件是目标职责拆分示例。
- 共同语义见 [session-service](../../../openspec/specs/session-service/spec.md)、[timeline-branches](../../../openspec/specs/timeline-branches/spec.md)、[tool-conversations](../../../openspec/specs/tool-conversations/spec.md) 和 [usage-statistics](../../../openspec/specs/usage-statistics/spec.md)。

## 读取链与边界

```text
公开句柄 → 固定 records + commitSeq → scope 解析 → 当前授权 → 纯投影/分页 → 交付前授权 → 返回
```

- 快照标识是数据一致性边界，不是权限凭证。
- `scope.py` 决定授权所依据的原 input、branch、head、commitSeq；正文读取仍用当前权限检查材料。
- 纯投影可组合已保存事实，但不得为“补齐视图”打开不可读附件、查询供应商、加载旧业务实现或恢复 session。
- 工具值可能引用附件，分片读取还需对 callRef/字段/offset 限界并确认当前读取权。
- 消息 cursor 固定到同一 branch/head/边界，后续提交不会改变这页含义。
- activity 属于观察投影，允许带有本进程临时预览；它不等于持久响应。
- response、tool facts、usage 等历史资源来自已提交事实。
- GET、列表和统计查询是纯读取。
- watch 属于 session 层的观察生命周期，其订阅与断连也不改变执行。

## 文件职责

| 文件 | 职责、上下游与单列原因 |
|---|---|
| [scope.py](scope.py) · [文件设计](scope.md) | 固定读取所需的 input/request/branch/head/commitSeq 以及授权来源记录；供其他读取操作复用。 |
| [session_view.py](session_view.py) · [文件设计](session_view.md) | 投影 session 标识、channel/kind、当前分支、能力、活动与实现兼容状态；向上供 SDK 调用方 返回公开摘要。 |
| [inputs.py](inputs.py) · [文件设计](inputs.md) | 按 requestId 取原输入或在稳定 cursor 下分页列举；重复提交/读取指向首个持久输入。 |
| [messages.py](messages.py) · [文件设计](messages.md) | 从指定 branch/head 的历史索引读取持久公开消息并分页；由 timeline 解析祖先路径，cursor 绑定读取边界。 |
| [activity.py](activity.py) · [文件设计](activity.md) | 返回当前 commitSeq 的活动投影，可附本地 partial 预览；从持久状态派生阶段、请求和对话状态，预览本身不成为持久事实。 |
| [response.py](response.py) · [文件设计](response.md) | 按原 requestRef 读取已提交模型响应与有序内容块；校验块和文本的对应关系并在交付前确认 input/source 权限。 |
| [context_budget.py](context_budget.py) · [文件设计](context_budget.md) | 从原冻结 requestRef 读取准备时的预算；上下文预算是请求事实，不按当前默认配置重新估算。 |
| [tool_facts.py](tool_facts.py) · [文件设计](tool_facts.md) | 按获准 request/investigation/conversation 范围分页投影已配对调用身份、状态和摘要；调用授权和 tool pairing 的持久事实，而非临时工具执行对象。 |
| [tool_value.py](tool_value.py) · [文件设计](tool_value.md) | 按 callRef、字段和有界字节 offset 读取 inline 值或附件切片；附件读取是单独的材料读取点，因此需要来源授权及 UTF-8 边界处理。 |
| [usage.py](usage.py) · [文件设计](usage.md) | 在固定快照中定位可见范围内的原 attempts，投影计量及分组；不调用模型、不补零、不因查询次数累计，也不按当前分支丢弃旧分支真实消耗。 |
| [safe_points.py](safe_points.py) · [文件设计](safe_points.md) | 按分支和固定边界列出可作为 rewind/continuation 的安全点；把可见候选映射到 timeline 检查，读操作本身不切换分支。 |

- 这些子文件按资源/范围分开，是为了让授权材料、游标语义和来源读取范围跟随具体查询。
- 它们共享只读快照，并不各自维护状态副本。
- 相邻的 [观察实现](../watch.py) 负责订阅/交付，不应与这些一次性查询混为一谈。

## 对抗性场景

- 读取结果已聚合但授权回调尚未返回时，records 更新到新 commitSeq：当前响应继续标记原快照序号，不混入新数据。
- session owner 可读公开消息，但对某来源材料没有读取权：不能由 owner 身份推导出附件/工具正文的读取许可。
- 使用旧 cursor、换 branch/head 或超出 `untilCommit`：返回范围错误，不悄悄从当前 head 开始。
- response 已持久化而服务后来 blocked：获准读取仍可返回该响应，查询不得顺手启动恢复。
- usage 只投影 attempt 已报告字段。未报告字段是未知，attempt 数大于零时不能按零计算；空范围才得到零。具体计量和超大整数规则以 usage spec 为准。

当前没有完整 transcript/export API；activity、response、messages、tool facts、usage 和预算是分别授权的有限读取视图。诊断读取边界见[观察设计](../../../docs/design/service/14-observability.md)。

[上一级模块](../README.md) · [完整文件索引](../../DIRECTORY.md)
