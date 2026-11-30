# Tasks

- [x] 已发布批次只解析一次,按 id 保存 `(commitSeq, value)`;读路径不再保留 JSON 文本,也不重解析。
- [x] `snapshot` / `versions` 返回独立副本,`seqs` 与 `until_seq` 语义不变;末端 `snapshot` 不随批次线性扫描。
- [x] `first_commit_seq` 只读目标首槽,不从包入口导出。
- [x] loop `nextBirth` 用 session 侧出生序号:严格更晚的最小 seq,同批不互截,未收尾旧轮仍被截断;workflow 不查该索引。
- [x] 追加失效、损坏打开仍为 `corrupt-session`、200 批 × 24 id 与全量重放逐项对照(含冷开)。出生索引的第一次仍遍历全部物理 key,热读不重建。
- [x] `storage/README.md`、`session/README.md` 与 native-runtime 的发布边界、`find_input` 条款同步。
