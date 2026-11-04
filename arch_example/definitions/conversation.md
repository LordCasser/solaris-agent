# configuration.py · 用什么模型、工具、期限和完成条件

接收由创建入口选定的普通 conversation 配置及输入绑定。interactive 主对话的职责、workflow 调查的 end schema、委派 target 的模型和工具范围来自不同声明；进入执行路径后，使用这次实际创建时确定的配置。这个分界使 loop 只需选择本轮调查配置，采样、工具及历史模块就能沿原输入取得同一份依据。恢复时重新检查可用实现和授权，新默认值只影响相应的新输入。[配置合同](../../openspec/specs/session-configuration/spec.md)

## 边界示例

workflow 的 request 与 investigate 可以指定同一模型，但只有调查拥有工具循环和 end 义务。构造的配置必须表达本次用途；仅据 model 名或 channel kind 选择行为会混淆两条路径。

[所属模块](../core/conversation/README.md) · [示例文件](conversation.py) · [相关现行合同](../../openspec/specs/conversation-delegation/spec.md)
