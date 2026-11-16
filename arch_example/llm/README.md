# 单次模型协议调用

## 文件

- [protocol.py](protocol.py) 与 [stream_event.py](stream_event.py) 定义单次发送及其增量、usage、完整 result 词汇。
- [chat_completions.py](chat_completions.py) 是当前内置协议实现。
- [credential_resolver.py](credential_resolver.py) 表达宿主按主体与非秘密引用取得当次凭证的回调。
- [model_error.py](model_error.py) 传递有限失败分类与重试提示，实际重试由 core/model 裁决。

## 边界

- provider 与模型目录属于 [definitions](../definitions/README.md)。
- 核心先冻结逻辑内容，协议只负责 wire 编码、发送及解码。
- 协议不会重新读取 timeline、选择其他模型或提交业务成功。
- 是否使用官方 SDK 取决于一次发送、完整终态、取消与错误证据能否保持。
- 当前实现采用现有客户端，并没有架构性的“零第三方模型 SDK”约束。
- 可选新协议待实际需求与合同验收，不保留未交付实现占位。

[模型接入设计](../../docs/design/runtime/07-models.md) · [核心模型调用](../core/model/README.md)
