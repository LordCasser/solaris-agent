# Tasks

- [x] `firstCommitSeq` 与 `versions()[0].commitSeq` 在上界、未知 id、同批、拒写和冷开上一致，且不克隆、不扫批次、不读其他 id 的版本槽。
- [x] loop `nextBirth` 仍是严格更晚的最小出生 seq：未收尾旧轮照样截断，同批出生不互为上界，区间内 round 变化仍是 `corrupt-session`，旧页上界看不见之后的轮。
- [x] 投影 N 个 input 时，兄弟正文不再经 `versions` 复制；同一上界的热读和续页不重建出生序号。workflow 投影不查该序号。
- [x] 对照旧的逐兄弟 `versions()[0]`，nextBirth 耗时随 N 的增长不再是二次。
