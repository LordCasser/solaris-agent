# activity.py

从 commit snapshot 及必要的本地活动摘要投影 conversation/request 活动；供 SDK activity 读取和 watch 首快照/更新复用。持久快照与临时活动分层，避免预览误当成已保存结果。

## 边界示例

调查正在等兄弟时可以显示等待状态；不需要为了显示 working 就发起一次模型轮询。底层通知只是唤醒，活动摘要必须仍与所选事实边界相符。

[所属模块](README.md) · [示例文件](activity.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
