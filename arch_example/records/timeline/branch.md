# branch.py

输入是 branch id 与其固定版本的 head；输出为可继承祖先、目标节点路径及该 head 可见记录范围。session/read、context/frozen_payload 和 rewind 校验都使用它。与 history index 分开，因为 branch 负责“选哪一条版本路径”，索引负责“沿路径快速定位哪些消息/来源”。head 无法解析或引用兄弟分支的条目时必须拒绝，不能回退到 session 当前分支。

## 边界示例

interactive 从已完成的第二轮分叉，第三轮回答仍可按原身份读取。新 branch 要继承截止点的路径而不拷贝、也不改写旧后缀。

[所属模块](README.md) · [示例文件](branch.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)
