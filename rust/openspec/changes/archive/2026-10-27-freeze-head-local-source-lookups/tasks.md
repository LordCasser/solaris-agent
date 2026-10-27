## Implementation

- [x] 1.1 实际 full/hot/各自 cold 复现同正文 turn alias 改变旧冻结来源，旧 Arc 保持原值。
- [x] 1.2 在共同 validator 固定已绑定输入三身份，并检查 previous/candidate 的 turn 归属。
- [x] 1.3 验证单 alias、同批冲突、身份更换/删除、合法 queued 绑定、parsed/terminal 更新和坏中间行。

## Validation

- [x] 2.1 默认 127 项/MCP 132 项完整回归、examples、fmt 与 diff 检查通过。
- [x] 2.2 实际 crate 源码外默认 3 项/MCP 4 项、OpenSpec strict 3/3 与 10 文档链接通过。
- [x] 2.3 三语言核对与独立对抗审查，由根任务统一归档。


## 三语言共同验收

本语言及[python 同项 change](../../../../../python/openspec/changes/archive/2026-10-27-freeze-head-local-source-lookups/tasks.md) 均完成原生修复、失败/恢复与实际分发包消费；[TypeScript](../../../../../typescript/docs/timeline-branches.md) 通过生产 Journal full/hot/cold 反例核对，仅需补测试。最终 Python 323、TypeScript 253、Rust 默认127/MCP132，相关包消费者均通过。独立交叉审查覆盖原采用过程、版本内来源、类型比较、候选发布和旧快照。

父级共同 HTTP13、workflow15、timeline4、Journal8 组三语言一致；Journal 新增真实已保存摘要重指和同正文输入 alias 两个完整持久反例。结果见[根验收](../../../../../docs/implementation-matrix.md)。四个SDK归档的81个运行时/构建文件与源码逐字节一致，版本/schema维持0.1.0。共同联测后cargo clean释放项目3.1 GiB，保留锁文件、分发包与全局缓存。
