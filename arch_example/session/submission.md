# submission.py

POST 接纳回执及按 requestId 查询/等待入口；其回执描述原接纳事实，不因稍后的关闭状态而被重写。等待通过 watch 读取，不拥有执行任务。

## 边界示例

submit 回执丢失后，调用方可从原 requestId 取回同一次工作并等待。等待者取消或退出只结束观察，不能替用户执行 cancel。

[所属模块](README.md) · [示例文件](submission.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
