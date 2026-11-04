# recovery_scan.py

扫描已持久 session 并对每个固定对象显式发起恢复。输出为恢复状态而非新的业务结果；它独立于 open，恢复要额外验证实现绑定、当前授权、期限与旧执行资格。缺依赖或授权未知时保持 blocked，不重新接纳旧输入。

## 边界示例

扫描拿到 B 的旧对象后等待 A 授权，期间 B 被删除并同 ID 新建。恢复应跳过原 B，不能按字符串 ID 重新查找后启动新 B。

[所属模块](README.md) · [示例文件](recovery_scan.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
