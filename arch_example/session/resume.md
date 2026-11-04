# resume.py

宿主显式恢复入口，从持久 stop/检查点开始复核 deadline、原 binding、剩余额度、实现和当前授权，再恢复原工作；单列是为了保证查询与登录不隐式唤醒执行。

## 边界示例

模型结果已经持久化而 workflow 尚未采用时重启。恢复沿原结果进入采用阶段，重新检查权限与期限，不再次调用同一模型去生产一个“差不多”的答案。

[所属模块](README.md) · [示例文件](resume.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
