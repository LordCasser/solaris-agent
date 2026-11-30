# `core/` 模块

核心执行组合层，将上下文组装、模型采样、五车道工具调度、旁路采样、跨对话协作、上下文召回、11 相位驱动器与只读视图拆分为内聚子包。

## 文件说明

- `__init__.py`：聚合导入全部 `core` 子包。

## 子模块

- [context/](context/README.md)：闭合单元切分（`u_<N>`/`c_<N>`）、选择性压缩计划校验与系统提示词/消息投影。
- [conversation/](conversation/README.md)：跨对话持久化收件箱与 [delegation/](conversation/delegation/README.md) 协作原语及防环等待图。
- [execution/](execution/README.md)：11 相位 `ConversationTurnDriver`、三维配额与单飞选择性压缩编排。
- [model/](model/README.md)：目录模型选择、请求冻结、流式单次尝试、调度历史投影与技能目录。
- [prompts/](prompts/README.md)：随 wheel 打包分发的 8 份系统提示词 Markdown 资产。
- [recall/](recall/README.md)：物理序 `recall_context` 检索与按需旁路综合。
- [sideband/](sideband/README.md)：100% KV Cache 前缀共享的非侵入旁路采样原语 `run_sideband` 与受控 `SidebandCommit`。
- [surface/](surface/README.md)：基于已提交记录派生的纯只读会话、工具事实与 Token 用量视图。
- [tool/](tool/README.md)：五车道 `TurnScheduler`、自适应聚拢 `SchedulingTurn`、HITL 门控、后台任务表与内置工具注册表。
