## Implementation

- [x] 1.1 Attempt final_fields、累计事件原子合并、确认依赖与安全整数。
- [x] 1.2 Chat Completions cacheWrite 与逐帧最终字段。
- [x] 1.3 完整物理 Records 的 scope/Metric/cache/byModel/byPurpose 投影与 Session/HTTP。
- [x] 1.4 句柄基础 read 与正文读取分离，固定快照、失权和关闭复核。

## Validation

- [x] 2.1 数字 fixture、非法事件、范围/loop/摘要、读取与提交失败竞争。
- [x] 2.2 默认/MCP 全量、examples/fmt/diff、实际 crate 源码外消费与 OpenSpec strict。
- [x] 2.3 独立审查与根共同验收后统一合并规格并归档。
