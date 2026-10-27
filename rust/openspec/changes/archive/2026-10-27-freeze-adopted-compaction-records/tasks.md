## Implementation

- [x] 1.1 固化实际 full/hot/独立 cold 的 S1→S2 红测试，确认 Stored::compact 的两阶段采用与恢复。
- [x] 1.2 同值重复允许，保存字段不变且只补首次 replacement；字段变更/删除拒绝。
- [x] 1.3 共用 validate_record_set 约束完整、写集及逐批 cold，坏中间行不能尾部伪修复。

## Validation

- [x] 2.1 对照 full/hot/cold、旧 Arc 快照、原请求、分叉与滚动摘要恢复；pending 候选结果保存后重开、首次采用与同值重试通过。
- [x] 2.2 replacement 候选真实 append 失败不发布；默认 127 项/MCP 132 项、examples/fmt/diff 通过；实际 crate 源码外默认 3 项/MCP 4 项、OpenSpec strict 3/3、10 文档链接通过。
- [x] 2.3 独立审查、核对共同合同后归档；不得计为 D-J02 已交付。


## 三语言共同验收

本语言及[python 同项 change](../../../../../python/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/tasks.md) 均完成原生修复、失败/恢复与实际分发包消费；[TypeScript](../../../../../typescript/docs/timeline-branches.md) 通过生产 Journal full/hot/cold 反例核对，仅需补测试。最终 Python 323、TypeScript 253、Rust 默认127/MCP132，相关包消费者均通过。独立交叉审查覆盖原采用过程、版本内来源、类型比较、候选发布和旧快照。

父级共同 HTTP13、workflow15、timeline4、Journal8 组三语言一致；Journal 新增真实已保存摘要重指和同正文输入 alias 两个完整持久反例。结果见[根验收](../../../../../docs/implementation-matrix.md)。四个SDK归档的81个运行时/构建文件与源码逐字节一致，版本/schema维持0.1.0。共同联测后cargo clean释放项目3.1 GiB，保留锁文件、分发包与全局缓存。
