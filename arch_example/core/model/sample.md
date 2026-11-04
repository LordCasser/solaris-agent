# sample.py

输入是已提交 request、原 owner/期限、当前 epoch 与模型配置；它检查调用资格并申请并发许可，按可信主体解析当次 credential，再将冻结 payload 交给 endpoint。凭证解析失败时先将请求置为 blocked 并返回，此时尚未登记 attempt；只有凭证可用且资格复核通过后才登记 attempt。它由 generation/conversation/compaction 调用，返回完整结果、原 attempt 错误或 blocked 状态，不拥有业务采用状态。授权和网络等待不能持有 session 写锁；外部等待结束后还要重查 epoch、停止状态和原请求是否仍有效。锁外等待避免远端延迟阻塞提交；复查避免等待期间已取消的请求被重新启动。

## 边界示例

在拿到许可和实际发送之间发生 close，旧 epoch 的调用必须停止。仅仅成功取得凭证或准备好请求并不能证明该调用实例仍有执行权。

[所属模块](README.md) · [示例文件](sample.py) · [相关现行合同](../../../openspec/specs/model-catalog/spec.md)
