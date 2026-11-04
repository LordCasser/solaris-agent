# closed_range.py

输入是冻结 history、当前 request 的保留尾部预算和原消息/调用引用；输出为按原位置标记的 `[from, to)` 闭合区间。`summary.py` 只对该区间采样，timeline/history index 提供按 head 读取。它与预算计算分开，因为预算说明“需要压多少”，闭合选择器说明“哪些事实可一起替换”。区间必须覆盖完整 assistant/tool 配对，避开当前输入及未闭合 call；恢复时按已持久化的原区间校验同一 history 版本，不能重新选择一段不同范围或把新提交消息混入旧候选。

## 边界示例

候选截点恰好落在 assistant 声明两个调用与第二个回执之间。必须退到闭合区间，否则后续请求会看到某个没有配对来源的工具结果。

[所属模块](README.md) · [示例文件](closed_range.py) · [相关现行合同](../../../../openspec/specs/tool-conversations/spec.md)
