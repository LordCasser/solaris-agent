# scope.py

固定读取所需的 input/request/branch/head/commitSeq 以及授权来源记录；供其他读取操作复用。将范围解析与内容格式分离，防止 caller 提供的 ID 扩张到任意 session 事实。

## 边界示例

分页开始时固定分支、head 与 commitSeq，随后发生 rewind 也只读取原范围。授权仍随交付重查，不会因为游标固定就永久获得读取权。

[所属模块](README.md) · [示例文件](scope.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
