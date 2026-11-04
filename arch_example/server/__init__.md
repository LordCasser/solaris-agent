# __init__.py

目标装配入口，组合 options、registry、storage 和 channel，再导出 `AgentServer`。输出是服务实例；独立存在是为避免包根重复实现生命周期。装配失败不得留下卷锁或半初始化 server。

## 边界示例

组装层建立卷 owner、部署定义和回调之间的关系，返回可用服务句柄。是否对外监听以及何时显式 recover 属于宿主启动顺序。

[所属模块](README.md) · [示例文件](__init__.py) · [相关现行合同](../../openspec/specs/session-service/spec.md)
