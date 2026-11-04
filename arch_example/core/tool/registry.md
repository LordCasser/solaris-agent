# registry.py

输入是宿主注册表、channel 工具上限和 conversation 选择；输出是当前模型可见/可执行的工具定义映射。server 装配时检查工具身份，conversation 准备请求时取有效子集，dispatch 仍逐 call 复查权限。与 `definition.py` 分开以便 registry 负责名称唯一性和选择交集，而 definition 保持工具本身合同；被排除的工具 schema 不应送给模型，强行调用也应拒绝。

## 边界示例

宿主可以注册一个当前 channel 从未选择的工具。它出现在 registry 只表示“系统知道怎么执行”，不能因此出现在模型请求或被成功派发。

[所属模块](README.md) · [示例文件](registry.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
