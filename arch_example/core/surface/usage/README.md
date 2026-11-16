# Usage：attempt 计量的只读聚合

## 事实归属

- usage 的持久事实归原模型 attempt：冻结 request 固定 provider/model、purpose 和执行归属；attempt 保存实际尝试及已知 usage 快照、逐字段最终确认。
- 统计只从这些事实投影，不维护第二个累计账本。
- 调用重试创建新 attempt。
- 同一 attempt 的流式累计更新按字段替换/补充而非逐事件相加。
- 重新查询和重放不重复计量。

当前 Python 计量与聚合在 [`core/surface/usage.py`](../../../../python/src/solaris_agent/core/projection/usage.py)，read 入口在 [`core/session/_queries.py`](../../../../python/src/solaris_agent/core/session/_queries.py)。细节由 [usage-statistics](../../../../openspec/specs/usage-statistics/spec.md) 规定，读取授权/快照由 [session-service](../../../../openspec/specs/session-service/spec.md) 约束。下面的 `.py` 文件是目标树职责示例。

## 文件职责

| 文件 | 职责、上下游与单列原因 |
|---|---|
| [aggregate.py](aggregate.py) · [文件设计](aggregate.md) | 在已授权且固定的 records snapshot 中按范围、模型和用途聚合原 attempts；下游返回 usage 读取视图。 |

## 计量语义

- 五项字段 `input`、`output`、`cacheRead`、`cacheWrite`、`reasoning` 是分别已知或未知的非负安全整数；缺失不是零。`total` 只在 input/output 都最终完整时为二者之和，缓存和 reasoning 不再叠加。
- 最终确认只来自协议明确给出的字段值；finish/DONE、HTTP 成功、业务成功和完整响应本身不补 finalFields。相同最终值重复上报幂等，不同最终值冲突拒绝；临时值可被合法较晚快照修正。
- 缓存分项独立确认。cacheRead/cacheWrite 的最终值需与最终 input 相容；reasoning 需与最终 output 相容。不能假设读写互斥或用差值补缺失字段。
- 聚合范围从已提交引用关系定位：session 包含所有已登记物理分支的 attempt；request/investigation 范围按监督树归属。输入视图可能重叠，不能将输入小计相加成 session 总量。
- 查询先固定完整 records snapshot/commitSeq，再定位 attempts 并做当前基础读取授权；不读取历史正文、附件或 BYOK，不因旧实现不可用而恢复。授权等待期间的新提交留给下一次查询。

## 失败与竞争

- attempt 的流先报告临时 `output=12`，最终快照确认 `output=10`：当前值应是 10，一次 attempt 计一次，而不是 22。
- 若 10 已最终确认，之后报 11 应整次拒绝且保留 10。
- attempt 只报告 input 未报告 output 时，已知 input 保留、output 未知，不能把失败请求记成零 output。
- 统计聚合期间 records 从 seq 10 前进到 11，当前结果仍标 seq 10。
- 统计整数超出精确安全范围时明确失败，不能舍入或漏掉部分 attempt。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)

确认写入归 [core/model/usage_confirmation](../../model/usage_confirmation.md)，此处只读聚合。
