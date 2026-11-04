# bounded_wait.py

按调用方给定期限和取消信号结束一次本地异步等待。输入是 awaitable、剩余时长和取消事件，输出原操作结果或超时/取消。它独立于 session stop，因为它不裁决持久状态，也不证明被取消的远端模型/工具没有执行；调用者必须沿原提交和未知结果规则处理。

## 边界示例

授权回调迟到可以放弃等待，已持有写入权的 Journal 追加却必须等发布或失败后再交接。两种 await 外观相似，只有前者适用这里的通用协作取消逻辑。

[所属模块](README.md) · [示例文件](bounded_wait.py) · [相关现行合同](../../openspec/specs/multilanguage-sdk/spec.md)
