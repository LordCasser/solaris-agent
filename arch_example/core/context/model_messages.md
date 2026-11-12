# model_messages.py

输入是冻结的指令层、材料值、闭合 history、新输入与工具提示；输出是协议无关的有序消息/工具描述。conversation 和 generation 使用它准备 request，endpoint 再映射为具体 wire role 与字段。这样历史顺序、来源语义不随供应商变化；将 provider 特例放在这里会让每个协议复制 session/timeline 规则。

## 边界示例

同一份证据进入调查和直接请求时，可以采用不同的任务指令。模型工具提示必须与本次实际 schema 一致；无工具请求不能因为输入文本提过工具名就获得该能力。

关联职责：[core/context/history_prefix.py](history_prefix.md) · [core/context/frozen_payload.py](frozen_payload.md)。

[所属模块](README.md) · [示例文件](model_messages.py) · [相关现行合同](../../../openspec/specs/timeline-branches/spec.md)

> **与 assembly/ 的关系**:上下文组装入口就是本文件(各语言对应 `messages.py`/`messages.ts`/`messages.rs`)。L0 围栏文本从 [prompts/](prompts/README.md) 的资产加载,L1 声明指令来自 definitions;L0 围栏与 L1 指令已经物理存在于持久历史第 0 条消息,这里只做一次投影,不重新前置前缀。L0→L3 的 [assembly/](assembly/README.md) 分层经评审判定不立项,不存在由它接管本文件职责的计划。
