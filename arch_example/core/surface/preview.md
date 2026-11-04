# preview.py

收纳流式 text/reasoning 的临时预览，并绑定原 requestRef 与 attempt；由模型流事件更新、由 activity/watch 展示。进程内 partial 会丢失，不可供恢复、计费或完整 transcript 重建。

## 边界示例

第一次 attempt 的 partial 在失败、重试或关闭后要清掉。即使第二次 attempt 的文本前缀相同，观察者也不能把两次拼成一份正式回答。

关联职责：[core/sampler/stream_attempt.py](../model/stream_attempt.md)。

[所属模块](README.md) · [示例文件](preview.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
