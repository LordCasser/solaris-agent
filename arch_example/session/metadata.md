# metadata.py

创建入口把应用 metadata 与初始化记录同批保存，读取时返回副本；单列是为了让创建重试不覆盖初值，也不把只读描述混入可变配置。

## 边界示例

两个 create 使用同一 ID 但带不同标签，应以第一个成功写入 init 的值为准。读取只返回副本，应用修改返回字典不会改写历史。

[所属模块](README.md) · [示例文件](metadata.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
