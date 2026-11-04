# volume_lock.py

在打开或修复任何 Journal 前取得数据卷单写者所有权，并在 server 完成受控 I/O 后释放。输入是卷路径，输出是持有期锁句柄。它独立于每 session Journal，因为约束跨 session 生效；第二进程打开同卷须拒绝，不能凭锁超时或 PID 判断接管。

## 边界示例

服务 A 正在等待最后一个未返回的写，服务 B 试图打开同卷。若在异步收尾前释放 OS 锁，B 就可能与 A 同时写；应将卷释放置于受控 I/O 收尾之后。

[所属模块](README.md) · [示例文件](volume_lock.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
