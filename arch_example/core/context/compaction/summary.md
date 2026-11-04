# summary.py

输入是原 request 的冻结 payload、闭合区间和该区间来源引用；输出是一个单独的 summary request/result 候选。sampler 执行请求并持久 attempt，summary 不能带工具，也不直接改 conversation history。把它与 adoption 拆开，可在摘要返回后、采用前崩溃时复用已保存候选；摘要 attempt 在途时恢复原 summary request/期限，不另发新候选。

## 边界示例

辅助摘要使用自己冻结的历史范围、用途和模型尝试。摘要请求返回文本只产生候选，不能马上覆盖原请求或历史正文。

[所属模块](README.md) · [示例文件](summary.py) · [相关现行合同](../../../../openspec/specs/tool-conversations/spec.md)

## 摘要与请求身份约束(设计 §8.5)

- 同一准备位置只压缩一次:压缩标记与摘要准备检查点**同批保存**;恢复继续原阶段,不重触发。
- 摘要请求自身**不递归压缩**,最多两次尝试;格式不合格按失败收尾,不进入"模型修复摘要"循环。
- 替代 payload 使用**新 requestRef**,继承原主请求的剩余额度与期限。
- 除严格满足本地预算外,provider 报超限(context-overflow)后,还须确认替换请求的估值**确实下降**才采用。
