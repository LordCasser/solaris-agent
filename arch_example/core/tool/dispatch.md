# dispatch.py

输入是已验证的 call、prepared arguments、一次性 context 和原 deadline；输出是执行结果/异常，之后由 evidence 保存。它由 batch 调用，在即将进入宿主回调前复查当前授权与停止。dispatch 不持 session 存储锁等待 MCP/HTTP/宿主网络；授权与外部 I/O 都在锁外等待，返回后再次检查 epoch 和资格，再提交事实。这样网络慢不会挡住取消或读取，且撤权/停止在等待期间生效时不会产生新的副作用。

## 边界示例

权限检查返回后，original turn 已收尾。此时应拒绝迟到派发；等待宿主或网络过程中不持 session 写锁，最终确认仍回到原调用资格。

[所属模块](README.md) · [示例文件](dispatch.py) · [相关现行合同](../../../openspec/specs/tool-conversations/spec.md)
