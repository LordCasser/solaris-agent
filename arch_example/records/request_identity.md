# request_identity.py

检查冻结 request、attempt 对原输入、owner、模型及版本引用的一致性；采样和恢复都依赖这些稳定身份，不能以当前配置替换历史请求。

## 边界示例

同一 requestRef 下的 attempt 可以增长；其来源 turn、绑定和冻结模型不能漂移。混用了另一分支同名 model 的记录必须在校验时识别。

[所属模块](README.md) · [示例文件](request_identity.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
