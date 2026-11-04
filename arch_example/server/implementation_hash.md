# implementation_hash.py

为被 session 引用的实现生成/选取内容身份。输入是部署产物与 channel 使用依赖，输出是固定摘要。它独立于版本字符串，因为恢复须判断真实实现是否仍匹配；摘要错误或实现缺失阻止执行，但不妨碍合同允许的只读已保存结果。

## 边界示例

部署产物 hash 反映对应 channel 的回调及依赖版本，证明“这里可用的是哪份实现”。它与证据附件内容校验用途不同，不应因为另一个 channel 变化而失效本 session。

[所属模块](README.md) · [示例文件](implementation_hash.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
