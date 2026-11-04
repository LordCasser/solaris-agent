## Why

[SDK 架构审查](../../../docs/reviews/sdk-architecture-review-2026-11-02.md)确认了协议停止事实被改写、rebind 后有效配置与历史前缀错位、委派遗漏输入材料来源及 Python 冷加载扩大为全局阻塞。主体归属和纯投影分散在 core 中，是这些错误的共同维护原因。

## What Changes

- 第一批恢复协议事实：三语言保留 provider 的明确停止原因，由原执行器拒绝 stop 携带工具调用；旧式 function_call 不转成普通正文成功。
- 第二批修复原输入和历史边界：新输入沿自身绑定构造前缀；替换范围来自原持久历史，公开历史按持久公开身份读取；当前读取权包含保留回答的原材料来源。TS 委派复用同一个输入归属入口。
- 第三批缩小 Python/TypeScript 全局门：Journal 加载、首次初始化归每 key 生命周期锁；扫描固定原对象与初始化状态，删除和 close 继续等待自己的受控 I/O。Rust 对应加载使用共享读锁，保持其原生边界。
- 将绑定解析、材料选择及模型消息投影收拢到现有配置、记录和 history 模块；修复 Python resume 登记与 MCP 初始化取消的局部所有权问题。

## Impact

这是既有 session-service、session-configuration、workflow-channel、timeline-branches 合同的实现修复，不增加公共实体、框架、兼容层、字段或依赖；包和 schema 版本保持 `0.1.0`。没有改写旧历史、冻结请求或提供存储迁移。

用户要求本轮暂不测试。当前交付实现、源码对抗复核和静态检查；未执行测试、探针、共同合同与分发消费，没有生成构建产物，不归档或登记为验收完成。其他 P2 与产品合同冲突独立处理。
