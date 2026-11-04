# close.py

使本地 epoch 失效，停止 timer/观察并等待受控 I/O 与任务收尾；保留持久检查点而不写成用户取消，因进程生命周期结束不等于业务停止。

## 边界示例

宿主退出会使任务失去本地执行资格，但原业务仍有恢复价值。完成在途文件操作、清理观察及释放资源后，下一 owner 才能显式恢复。

[所属模块](README.md) · [示例文件](close.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
