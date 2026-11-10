## 1. 实现

- [x] 阅读共享合同、原生说明、实际 Journal/历史/记录校验并核对 scoped Atlas 事实。
- [x] 测量原 Map 复制、版本更新、完整校验和冷重建，按证据确定改动范围。
- [x] 热候选与 timeline 索引共享现有 RecordTree，保留完整写入后的单次 State 发布。
- [x] 实施 key/缺失 key/存在性/分组反向约束与 loop 分轮，完整 validator 保留为冷重建及独立 oracle。

## 2. 验证

- [x] 合法 interactive、workflow 工具/父 checkpoint 和 compaction 每批与独立 Map 完整校验比较。
- [x] 验证新 attempt/call 影响旧记录、conversation id/role/count/turn、不可变正文/结果、compaction 来源与分组移出/移回。
- [x] 验证 physical/active 依赖边、旧 plan 在发布后释放、失败保留 prior plan、rewind 首写重建。
- [x] 验证 Promise 竞争、校验失败不发布、回调抛错、半行、完整行丢回执、旧快照、冷重建与迟到 callback/授权/停止原回归。
- [x] 提供可复跑的计数与独立墙钟入口，记录常规 attempt/result/terminal 与完整校验比较及剩余成本。
- [x] 完成最终 npm test、类型检查、真实 tarball 源码外消费、strict、共同 runners 与同行审查证据。
- [x] 父级统一完成共同验收和归档；本语言不自行归档或宣称三语言完成。
