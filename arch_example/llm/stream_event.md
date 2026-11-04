# stream_event.py

定义 adapter 到 sampler 的本地输入形态：内容增量、usage 片段和完整 result。endpoint 负责把 wire 差异归一，sampler 按 requestRef/attempt 归并并保存。单列事件合同是为了让预览与持久结果分开；只收到 delta/usage、尚无完整 result 时，连接结束仍属于未完成/失败 attempt。

## 边界示例

usage 是本次尝试的累计快照，delta 是临时内容，result 表示完整响应。将三者都按“新增文本”处理，会同时破坏计量、预览与停止语义。

[所属模块](README.md) · [示例文件](stream_event.py) · [相关现行合同](../../openspec/specs/model-catalog/spec.md)
