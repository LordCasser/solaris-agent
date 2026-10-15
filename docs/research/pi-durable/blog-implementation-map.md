# Pi Durable 技术博客：议题索引与实现核对地图

原文：[Earendil — Pi Durable](https://earendil.com/posts/pi-durable/)，发布 2026-10-01，读取 2026-10-15。本文不复制文章，按议题建立代码核对入口。博客是设计讲解，不是全部边界的形式化规范。

博客以长期运行、多会话、可恢复工具、扩展、压缩、应用状态、热替换和多客户端协作为主线。下面的实现注记基于所链接的源码/README和既有分析，不把博客示例当生产完整系统。

## 1. 时间与版本

- 博客示例指向当时 v1.0.0；网页内容会变化，本文记录读取日期，不声称网页本身不可变。
- 历史讨论报告使用 Pi 4270522473e677ddba7b093caa0064a3df51d459。
- 本轮补充源码固定于 `9a3ca68bda4db67efc506ec114bffe64635e8569`，package 1.2.0。
- API 语法随版本变化。例如当前 plan-mode 返回工具 `output`，历史博客示例有 `content`；复制示例前必须按对应版本接口核对，不能把片段当兼容性承诺。

## 2. 议题到代码/示例

| 议题 | 实现入口 | 可复核示例 | 核对问题 |
|---|---|---|---|
| 长运行与执行位置 | [node.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/env/node.ts) | [29-sandbox-per-conversation.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/29-sandbox-per-conversation.ts) | 环境接口和每会话执行环境；接口可替换不等于已经提供完整远程执行服务。 |
| 恢复与重试 | [tool.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/tool.ts) | [13-recovery.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/13-recovery.ts) | 重放安全与 intent/result 的边界；输入去重不能替代外部操作幂等。 |
| 并行会话与分叉 | [forks.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/session/forks.ts) | [02-forks.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/02-forks.ts) | 会话历史与 fork cut；活跃工作的 ownership 不能只靠复制历史推断。 |
| 扩展与提示词 | [registry.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/registry.ts) | [15-system-prompt.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/15-system-prompt.ts) | 安装、选择、section 渲染、系统变更记录是不同阶段。 |
| 工具与装饰 | [agent.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/agent.ts) | [30-tool-override.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/30-tool-override.ts) | 同名覆盖、wrap、过滤与模型可见性应分别验证。 |
| Hook 与工作单元 | [types.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/types.ts) | [24-child-tasks.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/24-child-tasks.ts) | 任务状态、依赖与清理；beforeTool 与观察 hook 的异常合同不同。 |
| 后台压缩与重置 | [compaction.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/compaction.ts) | [25-compaction.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/25-compaction.ts) | 后台计算与安全提交点要分开，旧历史保留不等于一直装入模型上下文。 |
| 应用状态 | [documents.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/documents.ts) | [01-documents.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/01-documents.ts) | Doc 的 scope/history/fork 是状态合同，模型投影和UI订阅还需接线。 |
| 运行时替换 | [registry.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/registry.ts) | [31-reload-and-restart.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/31-reload-and-restart.ts) | 在途实现、下一调用和重启恢复的版本不是一个概念。 |
| 多客户端观察与引导 | [view.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/harness/view.ts) | [21-late-join.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/test/examples/21-late-join.ts) | view/watch提供状态接入基础；多用户身份、ACL与网络入口仍由应用定义。 |

上述是覆盖地图；深读重点是提示词、registry、Plan/Doc 和控制关系，不能据地图声称已全面审计所有模块。当前没有运行这些示例或故障测试。

## 3. 存储保证需看具体后端

当前 README 明示：Memory 不落盘；SQLite 使用 WAL + synchronous=NORMAL，进程崩溃与断电/宿主故障的保证不同；JSONL 可选 fsync，并把历史保留在内存，因此长期内存增长特性与 SQLite 不同。存储默认由一个进程拥有，没有跨进程锁。

来源：[packages/durable/README.md](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/README.md#L657-L665)，具体实现目录 [packages/durable/src/storage/sqlite/index.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/sqlite/index.ts)、[packages/durable/src/storage/jsonl/index.ts](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/durable/src/storage/jsonl/index.ts)。这是阅读到的合同，非本轮断电实验。

## 4. Chord、Cordis 与扩展不是同义词

Chord 当前 README 描述跨进程对象引用、可观察JSON状态、snapshot/delta、principal、热替换与迁移。它与 Pi Durable 自己的 task/storage/extension 职责不同。请看 [packages/chord/README.md](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/chord/README.md)、[packages/chord/docs/spec.md](https://github.com/earendil-works/pi/blob/9a3ca68bda4db67efc506ec114bffe64635e8569/packages/chord/docs/spec.md)。

Cordis 则单列在 [插件架构研究](../cordis/architecture-overview.md)，用其上游源码及 DeepSeek Harness 的实际应用作证据。不要从名称接近推导依赖关系，也不要把 Chord 的能力全部归为 Pi Durable 已暴露的应用功能。

## 5. 待补的验证

- provider 对中途 system/tool 变化的实际编码与缓存影响；
- 插件替换/卸载时的在途调用与恢复不兼容；
- storage 故障、提交确认未知及外部副作用对账；
- fork 时任务引用、权限、UI订阅与旧工作归属；
- 扩展中动态读取AGENTS/skills的成本、来源可信度和一致性。

以上保留为调研问题，不被包装为本轮已经实现的Solaris能力。
