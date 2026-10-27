# 父子 conversation 并行委派与协调

## Why

W-07 与 W-08 的父子调查目前只有目标设计。workflow 只有一个活动调查，interactive 只有一个主 turn；两者均需让该 conversation 发起多个独立子调查，并在其运行时观测、补充信息和取消。用户要求有界递归、单向权限收紧，以及不消耗模型调用的 IDLE 等待。

## What Changes

- 新增共享 `conversation-delegation@0.1.0` 合同，先更新根 spec，再同步 TypeScript、Python、Rust。
- 三个 SDK 内建生命周期 ToolCall：`conversation_create`、`conversation_observe`、`conversation_cancel`。通信复用 `conversation_message` 的 `ask/send`，不新增独立 wait/get-result/send 工具。
- channel 冻结 `delegation.targets`、`delegation.maxGeneration`、`delegation.maxChildren`。根为第 0 代；最大代数同时约束模型工具装配和实际创建提交。
- 子 conversation 并行，父级可继续运行；工具及模型许可只包围实际外部 I/O，观测可挂起等待持久事实变化。
- 子级普通工具能力只能收紧；生命周期控制只能父级作用于直接子级。通信不转移权限，不暴露其他 conversation 的原始历史。

## Scope / Compatibility

复用现有 conversation、turn、callRef、request、消息和 session 提交边界；workflow 的单个 active 调查不变。普通外部工具批次仍串行。不引入通用任务 DAG、独立 Agent 类型、分布式或脱离父级生命周期的后台任务。loop 因复用 workflow 可使用相同配置；generation 保持无工具。

尚未正式发布，包及 schema 均保持 0.1.0；新增内部父子、消息与请求记录需要原实现身份恢复，不做旧格式迁移。新 schema 只有三语言完成验收后才登记为已交付。已有未提交的模型身份、用量、Journal 改动保持原样。
