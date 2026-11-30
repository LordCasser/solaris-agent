# Tasks

- [x] 已发布批次只解析一次，并维护 id→versions 索引；读路径不再保留批次 JSON 字符串。
- [x] `snapshot` / `versions` 返回独立副本，`seqs` 与 `untilSeq` 语义不变。
- [x] 追加失效、损坏打开仍为 `corrupt-session`、写失败不发布且 faulted、随机序列与全量重放逐项对照（含冷开）。
- [x] `typescript/src/storage/README.md` 与 native-runtime 中已过时的「每次从序列化批次重建」表述同步。
