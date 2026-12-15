# `internal/runtime` — L4 运行时执行栈父目录

本目录承载 Solaris Go SDK 的 L4 运行时子包，严格遵循层内偏序：
`errorpolicy / prompts / scheduler / taskboard / tools -> host -> context / interaction -> sideband -> collaboration -> execution`。

## 子包说明

- [errorpolicy/](errorpolicy/README.md)：L4.0 叶包，统一运行期模型错误处理策略（`ModelErrorPolicy`、`ModelErrorContext`、`ModelErrorSnapshot`、`ModelErrorDecision`、`ComputeRetryDelayMS` 与带硬安全天花板守卫的 `Evaluate`）。
- [prompts/](prompts/README.md)：L4.0 叶包，通过 `//go:embed` 编译期内嵌全部 8 份运行时提示词 Markdown 资产。
- [scheduler/](scheduler/README.md)：L4.0 叶包，五车道工具并发调度器与可取消关闭重建广播原语。
- [taskboard/](taskboard/README.md)：L4.0 叶包，对话任务板声明、校验与状态推进。
- [tools/](tools/README.md)：L4.0 叶包，工具 JSON Schema 校验、17 内建工具定义与有界产物/回执投影。
- [host/](host/README.md)：L4.1 共享会话宿主、短锁状态与原子提交编排层。
- [context/](context/README.md)：L4.2 八层上下文组装、输入校准、选择性压缩计划与回忆裁剪。
- [interaction/](interaction/README.md)：L4.2 持久化非破坏性 HITL 交互通道与订阅流。
- [sideband/](sideband/README.md)：L4.3 非侵入三阶段旁路采样、只读探针与受控 CAS 写回层。
- [collaboration/](collaboration/README.md)：L4.4 多对话协作原语、监督树与死锁检测等待图。
- [execution/](execution/README.md)：L4.5 11 阶段 ReAct 执行引擎、压缩、回忆与两阶段崩溃恢复层。
