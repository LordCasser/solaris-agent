# tool_pairing.py

检查原 ToolCall、模型响应、结果证据、配对回执和 end 候选引用；工具调用事实须闭合，不能把未配对或重复配对的结果呈现为完成。

## 边界示例

原响应可能含两个同名工具，使用文本或工具名配对会歧义。校验原 provider call ID、response 引用、所属 conversation/turn 和对应终态，才能可靠地恢复参数。

[所属模块](README.md) · [示例文件](tool_pairing.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
