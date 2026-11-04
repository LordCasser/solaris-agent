# source_refs.py

输入是冻结材料里的 callRef/requestRef、技能 ID 或原始消息来源；输出是可按原 head 解析的记录引用集合，供权限层逐项校验读取权。session read、context 准备和委派材料交付都会使用它。与 permission 分开，是因为此处回答“来源是哪条事实”，permission 回答“当前主体还能否读取”；来源存在不等于授权仍有效。冷恢复找不到原来源或来源越过冻结 head 时必须失败，不能按相同文本匹配替代记录。

## 边界示例

摘要或 ask 隐去了原始大段正文，后续读取仍需要追到原证据。这里保留引用链，使授权能核对真实来源，而不是从自然语言猜测它引用了谁。

关联职责：[core/context/history_prefix.py](history_prefix.md)。

[所属模块](README.md) · [示例文件](source_refs.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
