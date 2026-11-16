# prompts：上下文组装的文本资产

prompts 存放提示词文本资产:prompt 是数据不是代码,文案修改不触碰实现,资产与实现同包分发、单一来源。

## 架构位置与职责边界

本目录只放文本与占位符,不含逻辑:
- 资产由 [context](../context/README.md) 的组装入口读取并进入冻结 payload,因此同一 request 的重试复用同一份取值。
- 宿主提供的指令属于 [definitions](../../definitions/README.md) 的声明,不在此重复保存。
- `assembly` L0→L3 分层经评审判定不立项,L2 占位没有填充方。

在 arch_example 中本目录位于 `core/context/prompts`;TypeScript 把它提到 `core/` 一级,与 context 并列。

扩展阅读:[arch_example/core/context/prompts/README.md](../../../../arch_example/core/context/prompts/README.md);共同合同:[tool-conversations](../../../../openspec/specs/tool-conversations/spec.md)。

## 当前能力

已从 [arch_example/core/context/prompts](../../../../arch_example/core/context/prompts/README.md) 逐字节拷入 L0 foundation 两份与压缩摘要指令一份,
- 当前三份都有读取方:`baseline.md`(无工具围栏,generation 经 [context](../context/README.md) 读取)、
- `guard.md`(材料隔离围栏,F4 起 interactive 主 conversation 的私有前缀用它拼声明指令)与 `compaction/summary.md`(摘要指令模板,F10-1 起 [compaction.ts](../context/compaction.ts) 的 `summaryInstructions()` 读取,作为摘要请求的固定 system 消息)。
- 资产不是 TS 模块,`build` 在 `tsc` 之后把本目录复制到 `dist/src/core/prompts`;
- 修改文案不触碰代码。
- L2 sections 模板与占位填充不在计划内(`assembly` 分层不立项)。

## 文件

- `foundation/baseline.md`:无工具固定围栏(generation 经 `loadFence` 读取,`trim` 后拼接指令)。
- `foundation/guard.md`:材料隔离围栏(interactive 经 `loadGuard` 读取,作为主 conversation 私有前缀)。
- `compaction/summary.md`:阻塞摘要的固定指令(五节标题与 `[ref:ID]` 引用形态,`trim` 后作为摘要请求的 system 消息;采用前按五节结构与引用范围校验)。

上一级:[core](../README.md) · [TypeScript README](../../../README.md)
