# end.py

输入是 end ToolCall 的参数、调查范围和已提交工具事实；输出是校验通过的候选及原 end callRef。workflow/investigate 接收候选并在自己的 checkpoint/finish 中做采用决定。与普通工具执行拆开，是因为“调查可以结束”不等于“workflow 应当采用”；缺证据、schema 不符或工具结果未配对时，end call 失败收尾而不产出候选。

## 边界示例

模型返回一段结论文字却遗漏约定的 end。调查路径保留原响应并按原预算纠正；只有有效且已配对的 end 证据才能给父流程形成候选。

[所属模块](README.md) · [示例文件](end.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
