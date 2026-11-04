# checkpoint.py

定义 checkpoint 的保存与 finish 边界。输入是当前 invocation 的资格、候选 checkpoint/结果和待处理调用，输出是原 session 提交边界接纳的批次。它独立于 `advance.py`，因为回调返回不代表结果已采用。未收尾 child、过期调用资格、授权撤销或停止优先时拒绝推进；候选校验失败不部分应用状态。

## 边界示例

调查交来候选后，程序可因证据不足保持原阶段。此位置只在采用条件成立时更新 revision/进度，应用刷新页面不会把“子调查已完成”读成“整个流程已通过”。

[所属模块](README.md) · [示例文件](checkpoint.py) · [相关现行合同](../../../../openspec/specs/workflow-channel/spec.md)
