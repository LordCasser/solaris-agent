# OpenSpec 实施入口

需求见 [PRD](../docs/prd/README.md)，完整实施顺序见 [MVP 计划](../docs/prd/delivery-plan.md)。本目录使用默认 spec-driven schema，不自定义流程或增加运行时机制。

| 顺序 | Change | 状态 |
|---|---|---|
| P0 / MVP-0 | [build-durable-generation](changes/archive/2026-10-23-build-durable-generation/proposal.md) | 已验收并归档，规格已合并 |
| P1 / MVP-1 | [add-tool-workflows](changes/archive/2026-10-23-add-tool-workflows/proposal.md) | 已验收并归档，规格已合并 |
| P2 / MVP-2 | [add-interactive-channel](changes/archive/2026-10-23-add-interactive-channel/proposal.md) | 已验收并归档，规格已合并 |
| P2 / 独立特性 | [add-loop-channel](changes/archive/2026-10-24-add-loop-channel/proposal.md) | 已验收并归档，规格已合并 |
| P2 / 核心机制 | [add-blocking-compaction](changes/archive/2026-10-26-add-blocking-compaction/proposal.md) | 已验收并归档，规格已合并；不含手动和提前压缩 |

每项包含 proposal、specs、design、tasks。`tasks.md` 的复选框记录实现进展，不能因文档生成或格式检查通过而勾选。CLI 的 artifact complete 只说明文件齐备，不说明业务可用，也不会替项目检查跨 change 依赖。

`specs/` 保存已验收并合并的 P0、P1、P2 交互、loop 及阻塞压缩规格；实现及验证情况见[开发记录](../docs/development.md)。当前没有活动 change。其余方案按 PRD 排期，选中后再建 change。完成并验收一个 change 后再归档和合并规格，不能先将完整目标架构同步成当前产品行为。P4 业务未确认事项不建实现规格。

```sh
openspec list
openspec list --specs
openspec validate --all --strict --no-interactive
```

本机初始化和格式核验使用 OpenSpec 1.11.0；未安装新的运行时依赖或 AI 工具集成。结构依据见 [OpenSpec 官方入门](https://github.com/Fission-AI/OpenSpec/blob/main/docs/getting-started.md)。
