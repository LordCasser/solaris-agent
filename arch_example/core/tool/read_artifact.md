# read_artifact.py

输入是原 artifact ref、UTF-8 byte offset/limit、conversation scope 和当前执行资格；输出是有界文本片段与 nextOffset。模型通过该工具读取 evidence 中超出单次投影的长结果，session facts 也可由授权读接口分片。它不拥有 artifact 内容，只使用证据原 call 做来源授权；offset 落在 UTF-8 continuation byte、范围越界或撤权时返回错误。恢复读取也重新做授权，引用不等于权限。

## 边界示例

从另一个调查复制来一个真实的附件 ID 不构成合法交付。读取应同时匹配原证据与当前授权，再按合法 UTF-8 边界返回片段和下一偏移。

[所属模块](README.md) · [示例文件](read_artifact.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
