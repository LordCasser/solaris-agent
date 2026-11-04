# admission.py

接受当前授权后的 requestId/input，解析并绑定配置后提交；driver 只消费已提交输入。幂等归此入口，是为了在回执丢失或并发重试时保留唯一原工作。

## 边界示例

解析前遇到一个已接纳的 ID，即使传来不同正文也要在授权成立时返回原事实。落盘之后才允许响应和调度，否则断线重试可能让同一实际输入执行两次。

[所属模块](README.md) · [示例文件](admission.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
