# `core/` — 核心执行组合层

`core/` 是 Solaris Agent Rust 实现的核心执行组合层，负责将已提交的会话记录组装为模型上下文、驱动四类通道的模型采样与工具批次循环、管理受监督的父子对话委派，并从持久事实派生调用方可见的只读视图。

## 架构位置与职责边界

本目录的父模块声明位于 [../core.rs](../core.rs)。在整体分层中，`core/` 位于 [session/](../session/README.md) 之下、[records/](../records/README.md) 与 [llm/](../llm/README.md) 之上：

- **锁外异步 I/O 与锁内原子采用**：模型流式请求与外部工具执行均在 `SessionState` 锁外运行；每次异步等待返回后，均通过调用期资格守卫（`Qualification`）与会话提交边界复核生命周期与停止决定。
- **单向职责分工**：持久化语义归 `records/`，物理落盘归 `storage/`，接纳与停止裁决归 `session/`；`core/` 专注于上下文投影、采样与工具编排以及只读表面视图计算。

## 顶层入口文件与子模块说明

| 文件或子目录 | 功能说明 |
|---|---|
| [../core.rs](../core.rs) | 父模块声明，连接下列 7 个子模块并导出工具证据目录定位辅助函数 |
| [context.rs](context.rs) / [context/](context/README.md) | 模型上下文投影（固定围栏前缀、稀疏物理历史组装、取消轮停止说明）、阻塞上下文压缩纯规则层及 [context/prompts/](context/prompts/README.md) 提示词文本资产 |
| [conversation.rs](conversation.rs) / [conversation/](conversation/README.md) | 主对话与 `Turn` 记录管理、成组消息追加、同步收件箱投递（`inbox`）及 [conversation/delegation/](conversation/delegation/README.md) 受监督父子对话与有向等待图 |
| [execution.rs](execution.rs) / [execution/](execution/README.md) | 按完整模型 key 冻结、授权和派发模型请求、调用期资格守卫（`Qualification`）、阻塞压缩编排、双层调用配额（`tree_quota`）及 `generation`、`interactive`、[execution/workflow/](execution/workflow/README.md)、[execution/loop/](execution/loop/README.md) 执行策略 |
| [model.rs](model.rs) / [model/](model/README.md) | 逻辑模型请求冻结（`requestRef`、预算快照、三轴归属）、配置 `selection` 换算、单次 `attempt` 发送、流式预览观察与失败诊断过滤 |
| [recall.rs](recall.rs) / [recall/](recall/README.md) | 已采用压缩范围上的确定性召回与可选辅助合成纯规则层：系统 `recall` schema 识别、参数形状校验、域分离稳定引用、闭合语料单元、UTF-8 码点边界精读分页（≤4096 字节）、词法检索以及 [recall/synthesis.rs](recall/synthesis.rs) 的提示词窗口组装、严格输出校验与降级装页（不读日志、不授权、不采样） |
| [surface.rs](surface.rs) / [surface/](surface/README.md) | 从已提交记录派生的纯只读视图：会话摘要、输入进度与终态、已提交响应、冻结上下文预算、活动快照、工具事实分页、工具事件游标与五项 Token/缓存统计 |
| [tool.rs](tool.rs) / [tool/](tool/README.md) | 工具注册表、参数解析与附件持久化、串行与按 `max_concurrent_tools` 有界并发批次执行（`parallel`）、原始证据与有界投影、`read_artifact`、`recall`、`end` 及可选 `rmcp` 客户端 |
