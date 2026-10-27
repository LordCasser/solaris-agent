## Implementation

- [x] 1.1 固化无 head 摘要 S1→S2 的 full/hot 红测及数值→布尔字段类型红测。
- [x] 1.2 在原 full/hot/cold 记录校验中实施候选基础不变、一次补 replacement、采用后整值冻结。

## Validation

- [x] 2.1 验证采用前/后字段、删除/扩展/类型、同值、首次采用、独立 cold 与坏中间行。
- [x] 2.2 验证半行/完整行丢回执、重复取消/close、旧快照，完成原生全量与实际 sdist→wheel 默认/MCP consumer。
- [x] 2.3 父级共同验收及独立审查完成后归档；不合并其他冻结债务。


## 三语言共同验收

本语言及[rust 同项 change](../../../../../rust/openspec/changes/archive/2026-10-27-freeze-adopted-compaction-records/tasks.md) 均完成原生修复、失败/恢复与实际分发包消费；[TypeScript](../../../../../typescript/docs/timeline-branches.md) 通过生产 Journal full/hot/cold 反例核对，仅需补测试。最终 Python 323、TypeScript 253、Rust 默认127/MCP132，相关包消费者均通过。独立交叉审查覆盖原采用过程、版本内来源、类型比较、候选发布和旧快照。

父级共同 HTTP13、workflow15、timeline4、Journal8 组三语言一致；Journal 新增真实已保存摘要重指和同正文输入 alias 两个完整持久反例。结果见[根验收](../../../../../docs/implementation-matrix.md)。四个SDK归档的81个运行时/构建文件与源码逐字节一致，版本/schema维持0.1.0。共同联测后cargo clean释放项目3.1 GiB，保留锁文件、分发包与全局缓存。
