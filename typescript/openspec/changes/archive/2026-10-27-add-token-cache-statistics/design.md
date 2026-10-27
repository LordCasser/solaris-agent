# TypeScript token 与缓存统计实现

## Decisions

util.mergeUsage 为唯一事件合并规则；Attempt.finalFields 随 usage 同批保存，完整/增量 validator 检查最终值不可更改。usage.ts 从 Journal State 派生原 request/attempt/input/调查关联的共享 RecordTree 索引，不存累计总额。JSONL 重放与热候选调用同一 indexUsage，完整写后与 State 同时发布；rewind 保留物理事实。Session.usage 在授权前捕获索引和 seq，授权与交付复核基础读取权和关闭资格，HTTP 复用投影。

共同语义见[根 delta](../../../../../openspec/changes/archive/2026-10-27-add-token-cache-statistics/specs)。原生落点和验证见[模型与用量文档](../../../../docs/model-identity-and-usage.md)及[development](../../../../docs/development.md)。

## Validation

受控运行、类型检查及源码外实际打包消费分开记录；不把本地协议 fixture 当成真实 provider 联调。
