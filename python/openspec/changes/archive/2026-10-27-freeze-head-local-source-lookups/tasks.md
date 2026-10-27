## Implementation

- [x] 1.1 仓库红测复现固定 head/no-head input alias 与固定 View/旧 Records call alias。
- [x] 1.2 复用持久 root 的 turn/call 来源引用，删除共享 calls map，固定 turn 归属及 bound input 身份。
- [x] 1.3 统一 candidate/已发布 head 的两个 payload 投影入口，拒绝缺失 head/原输入。

## Validation

- [x] 2.1 验证同/不同正文、相同/兄弟 branch、同批 alias、queued/新 turn、旧 snapshot、独立 cold、调用/附件和坐标身份。
- [x] 2.2 验证半行/完整行丢回执、重复取消/close、首次采用候选 head，完成原生全量及实际 sdist→wheel 默认/MCP consumer。
- [x] 2.3 父级共同验收及独立审查完成后归档；current spec 由父级统一合并。


## 三语言共同验收

本语言及[rust 同项 change](../../../../../rust/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/tasks.md) 均完成原生修复、失败/恢复与实际分发包消费；[TypeScript](../../../../../typescript/docs/timeline-branches.md) 通过生产 Journal full/hot/cold 反例核对，仅需补测试。最终 Python 323、TypeScript 253、Rust 默认127/MCP132，相关包消费者均通过。独立交叉审查覆盖原采用过程、版本内来源、类型比较、候选发布和旧快照。

父级共同 HTTP13、workflow15、timeline4、Journal8 组三语言一致；Journal 新增真实已保存摘要重指和同正文输入 alias 两个完整持久反例。结果见[根验收](../../../../../docs/implementation-matrix.md)。四个SDK归档的81个运行时/构建文件与源码逐字节一致，版本/schema维持0.1.0。共同联测后cargo clean释放项目3.1 GiB，保留锁文件、分发包与全局缓存。
