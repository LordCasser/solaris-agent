# branch_integrity.py

检查 timeline 节点的出生版本、父子路径、安全点、冻结来源与分支切换；消息祖先可继承，但不能借 rewound head 改写旧提交事实。

## 边界示例

新枝继承父节点的历史前缀，不能继承父节点后来新增的记录版本。冻结节点“出生时看到什么”必须能在热提交与冷重开中得到同一答案。

[所属模块](README.md) · [示例文件](branch_integrity.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
