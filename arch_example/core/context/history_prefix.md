# history_prefix.py

输入是指定 conversation 的持久消息引用和调用方请求的前缀边界；输出是可继承的闭合消息前缀，并标记初始化私有前缀与公开消息的来源。context 组装、compaction 选区和冻结重建都会用它。与 timeline 索引拆开，是因为 timeline 说明版本归属，prefix 决定模型对话结构是否闭合；若末尾 assistant 声明了 ToolCall 而对应回执未闭合，前缀必须停在它之前。

## 边界示例

一次交互 rebind 改变了前缀的长度。替换旧前缀时要按原持久公开消息的位置定位，不能用新指令的条数推算旧历史边界。

关联职责：[core/context/source_refs.py](source_refs.md) · [core/context/model_messages.py](model_messages.md)。

[所属模块](README.md) · [示例文件](history_prefix.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
