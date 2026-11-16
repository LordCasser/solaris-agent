# Compaction：只替换完整闭合的历史区间

## 边界

- Compaction 在上下文超过预算时，以一次独立、可恢复的摘要请求压缩足够老且闭合的历史，再由原请求所有者决定是否采用替代 payload。
- 它不删除原始消息，也不直接结束 turn。
- 候选 summary、summary attempt、替代 request 与采用引用沿用原记录，session 的提交边界负责持久化。
- timeline 仍解释各 head 所见版本。

## 路径

- 先由 `closed_range.py` 选择完整的 assistant 消息和工具批次区间，并保留当前输入及尚未闭合工作。
- `summary.py` 从原 request 冻结摘要 payload、发起有界模型请求并保存候选。
- `adoption.py` 校验候选来源、覆盖范围和预算收益，然后提交 replacement request 与采用引用。
- summary 失败、超时或无效时，原请求和历史仍在，不能先删历史再补摘要。

## 文件职责

- [closed_range.py](closed_range.py) · [文件设计](closed_range.md)　输入是冻结 history、当前 request 的保留尾部预算和原消息/调用引用；输出为按原位置标记的 `[from, to)` 闭合区间。
- [summary.py](summary.py) · [文件设计](summary.md)　输入是原 request 的冻结 payload、闭合区间和该区间来源引用；输出是一个单独的 summary request/result 候选。
- [adoption.py](adoption.py) · [文件设计](adoption.md)　输入是 summary 候选、来源 request、原区间及重新估算后的 replacement payload；输出是“拒绝”或一批原子变化：replacement request、compaction replacement 引用和后续 head 可见摘要关系。

## 上下游

- context 组装原 payload。
- sampler/endpoint 执行摘要模型调用。
- session commit 持久化候选和采用。
- 之后 context 按采用记录投影摘要。
- 实现参照：[Python compaction 执行](../../../../python/src/solaris_agent/core/execution/_model.py)、[Python 上下文投影](../../../../python/src/solaris_agent/core/context.py)。
- 设计：[上下文压缩](../../../../docs/design/runtime/15-context.md)、[分支与摘要投影](../../../../docs/design/runtime/16-timeline-branches.md)。
- 合同：[工具对话](../../../../openspec/specs/tool-conversations/spec.md)、[timeline branches](../../../../openspec/specs/timeline-branches/spec.md)。

## 失败例

- 摘要服务返回了文本，但它引用的是 request A，候选记录却声称覆盖 request B 的历史范围。
- `adoption.py` 应拒绝该候选，不应产生 replacement，也不应把 B 的原消息从模型历史中移除。
- 重启后从原摘要记录和 attempt 恢复，已保存候选不得被重复采样或被迟到结果覆盖。

[上一级模块](../README.md) · [完整文件索引](../../../DIRECTORY.md)
