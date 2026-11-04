# session_registry.py

按 channel 与 sessionId 合并并发加载，串行化相同对象的创建、删除和失效。输入是逻辑 session 身份，输出是唯一活动句柄；独立于 Journal，因为 registry 管进程内对象唯一性而非持久记录。并发 create/open/delete 不能同时发布两个活对象。

## 边界示例

同一身份并发 open/create 只应共享原一次加载；若两份 Journal 各自缓存 seq，单进程也可能给同一个批次分配冲突的序号。

[所属模块](README.md) · [示例文件](session_registry.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
