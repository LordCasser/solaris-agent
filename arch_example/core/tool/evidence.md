# evidence.py

输入是宿主返回的原始 JSON 值、错误标志和结果大小；输出是原始证据（内联值或校验过的 artifact ref），由原 call 持有。facts/read_artifact、恢复和模型投影都从它读取。若例如告警查询返回 800 条记录，原始 800 条仍应保存在 evidence/artifact；这份值是审计与后续精确查询依据，不随模型上下文截短。写 artifact 未确认或 digest 不符时不能记成功证据。

## 边界示例

调查查询命中 800 条日志，即使模型回执只列其中两条，原始事实仍需按原 call 身份保存。若后续格式化失败，有证据可用来继续原处理。

关联职责：[core/tool/model_projection.py](model_projection.md) · [skill/loader.py(技能加载目录已按口径裁决移除,见 proposals)。

[所属模块](README.md) · [示例文件](evidence.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
