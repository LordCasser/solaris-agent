# model_messages.py

输入是冻结的指令层、材料值、闭合 history、新输入与工具提示；输出是协议无关的有序消息/工具描述。conversation 和 generation 使用它准备 request，endpoint 再映射为具体 wire role 与字段。这样历史顺序、来源语义不随供应商变化；将 provider 特例放在这里会让每个协议复制 session/timeline 规则。

## 边界示例

同一份证据进入调查和直接请求时，可以采用不同的任务指令。模型工具提示必须与本次实际 schema 一致；无工具请求不能因为输入文本提过工具名就获得该能力。

关联职责：[core/context/history_prefix.py](history_prefix.md) · [core/context/frozen_payload.py](frozen_payload.md)。

[所属模块](README.md) · [示例文件](model_messages.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)

> **与 assembly/ 的关系**:文本资产化后,本文件的职责由 [assembly/assembler](assembly/README.md) + [prompts/](prompts/README.md) 承接(L0-L2 段组装);model_messages.py 保留为组装入口的实现占位,文案常量应删除并改从资产加载。此标注消除双源。
