## Why

单次生成不能完成需要取证的调查。下一步需要让模型在有限工具范围内调查，并让程序保存阶段结论和决定后续流程，而不依赖模型自报完成或保持调用方连接。

依据：[workflow PRD](../../../../docs/prd/workflow.md)，W-01 至 W-04。优先级 P1，对应 MVP-1；依赖已验收的 [build-durable-generation](../2026-10-23-build-durable-generation/proposal.md)。实现与技术场景测试已完成并归档；真实业务 MCP 和告警 schema 尚未确认。

## What Changes

- 加入一个 turn 的调查 conversation、串行工具批次及 MCP/native 统一执行门。
- 保存工具证据、模型投影和有限收尾，按原记录恢复；每次调用检查完整预算，超限失败。
- 提供程序检查点 workflow、受控直接请求和调查入口，逐阶段显示已提交进度。
- 使用固定阶段和受控 MCP fixture 验证；不固化告警字段或真实报告枚举。

不做动态规划、模型 delegate、interactive、压缩摘要、工具并行、ask/send、权限自动分类或业务反馈。W-05 阻塞压缩另列 P2 特性，不是固定调查流程的验收前提。

## Capabilities

### New Capabilities

- `tool-conversations`：受限模型与工具调查循环、结果检查点、上下文预算和收尾。
- `workflow-channel`：一次输入驱动的程序流程、阶段结果和可恢复进度。

### Modified Capabilities

无；沿用前置 change 的 session-service，不改其身份、接纳和生命周期合同。

## Impact

扩展原 core、工具连接和 channel 装配，不引入另一套调度器或会话库。新增官方 MCP 客户端依赖应按实际装配使用。业务 MCP 联调另须用户确认数据与权限，固定 fixture 的通过只证明骨架行为。
