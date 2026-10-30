## 1. Shared contract
- [x] 1.1 编写 proposal、design 与共同 delta，固定工具默认值、材料读取及配置命名。
- [x] 1.2 更新共同基线、当前架构说明及共享消费 runner；保留 archive 原历史。

## 2. TypeScript
- [x] 2.1 更新注册入口、configurations、单工具集合及配置选择上下文；见 [语言架构](../../../../typescript/docs/architecture.md)。
- [x] 2.2 异构委派、来源读取拒绝、继承/空/交集、系统工具及冷恢复对抗验证。
- [x] 2.3 原生回归和源码外 tarball 消费，记录证据。

## 3. Python
- [x] 3.1 更新原生配置、公开入口、持久校验及授权路径；见 [语言架构](../../../../python/docs/architecture.md)。
- [x] 3.2 异构委派、来源传播与撤权、默认集合和恢复对抗验证。
- [x] 3.3 原生回归和非 editable wheel 消费，记录证据。

## 4. Rust
- [x] 4.1 更新原生 builder/JSON、配置和授权路径；见 [语言架构](../../../../rust/docs/architecture.md)。
- [x] 4.2 默认/MCP 特性、异构委派、来源与恢复对抗验证。
- [x] 4.3 源码外 crate 消费，记录证据；共同验证后清理本项目 target。

## 5. Acceptance
- [x] 5.1 共同 runner 对照实际 API 和失败结果；复核来源、当前权限、停止和恢复不扩权。
- [x] 5.2 OpenSpec strict 校验通过，更新实现矩阵及已交付映射；全部完成才归档。

验收记录（2026-10-29）：TypeScript 325 项原生测试及源码外 tarball/MCP 消费；Python 419 项原生测试及默认/MCP wheel 源码外消费；Rust 默认/MCP 全套及最终 crate 源码外消费通过。共同 workflow 15、delegation 4、configuration 3、model/usage 23、HTTP 15、Journal 8、timeline 4，合计 72 组均由三语言通过。根与三语言 OpenSpec strict 通过。

对抗审查补齐：目标材料 read 拒绝只失败本次创建，不终止仍获准的父级；计量 fixture 改为比较持久 attempt 事实，排除快照 commitSeq，不将实际协议派发次数等同于已登记 attempt。均有定点复验及对应包消费，未加重试或等待墙。Rust target 在归档前统一清理。
