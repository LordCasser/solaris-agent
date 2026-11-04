# binding.py

从创建/重绑定记录为输入解析固定实现、配置和来源快照，供 driver、恢复及读取授权复用；单列是为了让后续部署默认值变化不改写旧工作。

## 边界示例

rebind 后新输入可使用新指令，旧结果读取仍查旧来源。按 input 找原绑定比从 server 取“当前配置”多一步，却保证旧请求语义可复查。

[所属模块](README.md) · [示例文件](binding.py) · [相关现行合同](../../../openspec/specs/session-service/spec.md)
