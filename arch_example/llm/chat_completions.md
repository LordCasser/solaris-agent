# chat_completions.py

输入是模型目录解析结果、冻结 payload、当次凭证和 headers；它编码当前 Chat Completions 请求，并把 provider 流解为统一 `stream_event.py` 事件。sampler 负责消费这些事件并保存 attempt。适配层只解释 wire 形态，因此 toolCalls、reasoning/text blocks 等供应商表示在这里解码，但业务 ToolCall 配对仍交给 tool/conversation。断流、错误帧或无效终帧形成模型错误，不能交付半个 assistant 响应。

## 边界示例

流中既有正文又有 reasoning 或工具参数片段。适配器保持各类内容的顺序和真实结束原因，执行者才有证据判断能否组成一次可采用的响应。

[所属模块](README.md) · [示例文件](chat_completions.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
