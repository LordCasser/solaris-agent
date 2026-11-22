# `core/` — 核心执行组合层

`core/` 是 Solaris Agent 的核心执行组合层，负责将已提交的会话记录组装为模型上下文、驱动模型采样与工具批次循环、管理受监督的父子对话委派，并从持久事实派生调用方可见的只读视图。

## 架构位置与职责边界

在整体分层中，`core/` 位于 [session/](../session/README.md) 之下、[records/](../records/README.md) 与 [llm/](../llm/README.md) 之上：

- **结构化端口解耦**：`core/` 不反向导入 `session/`。所有需要落盘提交、调用宿主授权或解析凭证的操作，均通过 `session/` 在调用点注入的结构化端口（如 `TurnContext`、`WorkflowPort`、`DelegationPort`、`ToolChain`）完成。
- **异步 I/O 与提交临界区分离**：模型流式请求与外部工具执行在无锁异步状态下运行；每次异步等待返回后，均在单会话提交边界重新核对会话生命周期、`invocation` 资格与停止决定。

## 子模块导航

本目录无直接 `.ts` 源码文件，功能按职责划分为以下 8 个子模块：

| 子目录 | 架构职责 |
|---|---|
| [context/](context/README.md) | 模型上下文组装（固定围栏前缀、有效历史投影、取消轮停止说明）与阻塞上下文压缩纯规则层 |
| [recall/](recall/README.md) | 已采用压缩范围上的确定性召回：参数形状、稳定引用、精读分页与词法检索。不读日志、不授权、不采样 |
| [conversation/](conversation/README.md) | 单个对话的消息与 `Turn` 记录管理、工具配对校验、收件箱投递（`inbox`）及 [delegation/](conversation/delegation/README.md) 受监督父子对话与有向等待图 |
| [execution/](execution/README.md) | 模型请求派发（`dispatchAttempt`）、阻塞压缩编排、输入树共享配额（`treeQuota`）及 [interactive/](execution/interactive/README.md)、[workflow/](execution/workflow/README.md)、[loop/](execution/loop/README.md) 执行器 |
| [model/](model/README.md) | 逻辑模型请求冻结（`requestRef`、预算快照、三轴归属）、配置 `selection` 换算、单次 `attempt` 执行、流式预览观察与失败诊断过滤 |
| [prompts/](prompts/README.md) | 随包分发的系统提示词文本资产（`baseline.md`、`guard.md`、`summary.md`） |
| [surface/](surface/README.md) | 从已提交记录派生的纯只读视图：会话摘要、输入进度与终态、响应、上下文预算、活动、工具事实分页、工具事件游标与五项 Token/缓存统计 |
| [tool/](tool/README.md) | 工具注册表、JSON Schema 校验、参数持久化、串行与按 `maxConcurrentTools` 并发批次执行、原始证据与不可变附件、有界投影、`read_artifact`、`end` 与 MCP 客户端 |
