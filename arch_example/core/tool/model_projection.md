# model_projection.py

输入是从 evidence 恢复出的原始结果、工具定义的 `to_model` callback 和模型输出字节上限；先对独立副本执行宿主 `to_model(data)`，再检查返回值为文本并施加 UTF-8 字节上限/附件引用包装，输出只供 tool message 和下一轮模型上下文。以 800 条告警查询为例，宿主可以把原始行投影成“共 800 条、按严重度计数、若干高优先级条目及查询范围”，保留原 evidence artifact 供 `read_artifact` 分片复核；这不是 SDK 自动聚合告警。与 evidence 分开可让业务摘要改变而不改变原始事实；恢复优先从已保存 evidence 重新完成投影，不重跑查询。

## 边界示例

模型下一步是判断是否扩大时间范围。业务 to_model 可以带上查询范围、覆盖情况和代表性记录，再由 SDK 按预算形成模型可见结果；简单截断前几行可能正好漏掉决定性证据。

关联职责：[core/tool/evidence.py](evidence.md) · [core/tool/receipt.py](receipt.md)。

[所属模块](README.md) · [示例文件](model_projection.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)

## 恢复时的投影边界

正常恢复复用 evidence 并重做必要投影;**已有停止决定时不得重投影生成成功正文**,只允许通用停止回执(见 [recovery](recovery.md) 三分流)。
