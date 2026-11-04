# advance.py

从已提交 checkpoint 运行宿主流程，解析稳定 key 的既有 request/investigate 结果，并调用应用推进回调。输入是原 workflow 状态和期限，输出是新检查点、待等待工作或候选完成。恢复时重入回调而非恢复进程栈；同 key 绑定的配置/材料改变须冲突，不得重复执行已保存结果。状态由 session 拥有，流程执行受 session 的资格和授权检查约束。

## 边界示例

授权等待或重启后再次进入同一 checkpoint 很正常。宿主用稳定 key 请求原调用，等结果出现后才 save；若每次 advance 都无条件生成新 key，一次调查会不断重复启动。

关联职责：[channel/loop/round.py](../loop/round.md) · [channel/workflow/investigate.py](investigate.md)。

[所属模块](README.md) · [示例文件](advance.py) · [相关现行合同](../../../../openspec/specs/workflow-channel/spec.md)
