# definition.py

声明 `initial`、`advance`、可选 `progress` 及输入/输出处理器。输入为应用回调和配置，输出为可由 session 锁定的 workflow 定义。它独立于推进逻辑，使静态 callback 身份与一次运行的 checkpoint 分开；缺少必要入口或完成 schema 不可用时不能创建可执行定义。合同见 [workflow-channel](../../openspec/specs/workflow-channel/spec.md)。

## 边界示例

两种业务都可能有“调查”阶段，但采用标准不同。工厂保存各自的部署代码约定，运行中持久保存的是 checkpoint 和结果，而不是宿主函数或调用栈。

[所属模块](../core/execution/workflow/README.md) · [示例文件](workflow_channel.py) · [相关现行合同](../../openspec/specs/workflow-channel/spec.md)
