# 异步工具调度实验设计

以最新评审稿 [TypeScript 异步工具调度实验（项目 2）](../../../docs/design/validation/typescript-async-tool-scheduling-experiment.md) 为实现依据。该文档约定 Turn 事件调度器与固定队列模型、模型调度字段（`queue_id`／`force_serial`）与调用身份解析、声明／配对／执行／结果的分离纪律、传输确认屏障的三个持久时刻、采样触发与零采样等候、服务与系统工具的运行边界、模型可见的 `<tasks>` 快照投影，以及 TypeScript 验收计划（含固定队、迟绑定自动分派、传输确认、结果／恢复／权限／控制／service 与包验证的反例矩阵和有限状态探针结果）。此变更保持开放，供实验完成后评估共同合同与跨语言采纳。
