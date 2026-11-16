# Pi coding-agent：经典 CLI/TUI 运行链

| 文档 | 一句话定位 |
|---|---|
| [从输入到最终完成](input-to-completion.md) | CLI 装配与输入处理、AgentSession、agent-core 循环、provider wire/stream、实际工具、会话存储、UI、取消与恢复。 |
| [Pi 包和接口组织](../../comparisons/software-engineering/pi.md) | 同一仓库各包的依赖与接口。 |
| [Pi Durable](../pi-durable/README.md) | 另一套运行时，单独分析其 Conversation、Task、Doc 和持久化语义。 |

固定版本为 `earendil-works/pi@9a3ca68bda4db67efc506ec114bffe64635e8569`。

- 本专题是静态源码追踪，不是本轮启动产品或运行测试的记录。
- 不能把历史实验入口或同仓 Durable 能力自动套到经典 CLI 的当前调用链。
