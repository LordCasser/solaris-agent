# `core/` — 核心执行组合层

`core/` 是 Solaris Agent Python 实现的核心执行组合层，负责将已提交的会话记录组装为模型上下文、驱动四类通道的模型采样与工具批次循环、管理受监督的父子对话委派，并从持久事实派生调用方可见的只读视图。

## 架构位置与职责边界

在整体分层中，`core/` 位于 [session/](../session/README.md) 之下、[records/](../records/README.md) 与 [llm/](../llm/README.md) 之上：

- **载体委托与单向解耦**：`core/` 不反向导入 `session/`。所有需要落盘提交、调用宿主授权或解析凭证的操作，均通过传入的会话或对话载体（`Session`、`ConversationRun`、`Investigation`、`Child`）的单下划线委托入口完成。
- **异步等待与同步采用分离**：模型流式请求与外部工具执行均在提交临界区外异步运行；每次 `await` 返回后，均通过调用期资格守卫（`Qualification`）与会话提交边界复核生命周期与停止决定。

## 模块文件与子包导航

- [`__init__.py`](__init__.py)：核心执行组合层子包标记。

| 子包目录 | 架构职责 |
|---|---|
| [context/](context/README.md) | 模型上下文组装（固定围栏前缀、有效历史投影、取消轮停止说明）与阻塞上下文压缩纯规则层 |
| [conversation/](conversation/README.md) | 主对话与 `Turn` 记录管理、成组消息追加、同步收件箱投递（`inbox`）及 [delegation/](conversation/delegation/README.md) 受监督父子对话与有向等待图 |
| [execution/](execution/README.md) | 共享模型轮次派发（`round`）、调用期资格守卫（`qualification`）、阻塞压缩编排（`compaction`）、双层调用配额（`tree_quota`）及 `generation`、`interactive`、[workflow/](execution/workflow/README.md)、[loop/](execution/loop/README.md) 执行器 |
| [model/](model/README.md) | 逻辑模型请求冻结（`requestRef`、预算快照、三轴归属）、配置 `selection` 换算、单次 `attempt` 执行、流式预览观察与失败诊断过滤 |
| [prompts/](prompts/README.md) | 随包分发的系统提示词文本资产（`baseline.md`、`guard.md`、`summary.md`） |
| [recall/](recall/README.md) | 已压缩历史的确定性召回：参数、引用、分页与词法检索。范围和授权在会话 |
| [surface/](surface/README.md) | 从已提交记录派生的纯只读视图：会话摘要、输入进度与终态、响应、上下文预算、活动、工具事实分页、工具事件游标与五项 Token/缓存统计 |
| [tool/](tool/README.md) | 工具注册表、参数解析与不可变附件持久化、串行与按 `maxConcurrentTools` 有界并发批次执行、原始证据与有界投影、`read_artifact`、`end` 及可选 `mcp` 客户端 |
