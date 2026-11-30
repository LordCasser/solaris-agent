# Loop 投影只取下一轮出生序号

## Why

loop 频道投影一个 input 时，`capture()` 为了 `nextBirth` 对每个兄弟调用 `versions(id)[0]`。T1 之后这次调用不再重解析批次，但仍克隆该兄弟的整份 value。兄弟是否终态与这个上界无关，计算只需要严格更晚的最小出生 commitSeq。

## What Changes

- `Journal.firstCommitSeq(id, {untilSeq})` 返回该 id 在上界内的首次提交序号。一次索引查找，只读首个版本槽，不克隆 value，不扫描批次或其他 id。它不认识 `input:`、round 或 workflow，也不从包入口导出。
- session 在 `inputs.ts` 按 `(journal, untilSeq)` 记住已发布 input 的升序出生序号。`capture()` 只取严格大于自身出生的下一个序号；同批出生不互相截断。同一上界的后续投影和续页复用这份序号，冷开是新 journal，重新从已发布提交建立。
- 非 loop 投影不查这组序号。workflow 版本区间、空区间和区间内 round 不一致的 `corrupt-session` 判据不变。

## Impact

- 无公开 API、JSONL 形状或错误码变化。包版本保持 0.1.0。不动根 spec。
- 这不是和物理记录总数解耦：一个上界的第一次仍会走一遍调用方已经持有的全量 key，每次投影自己的 `snapshot` 仍按批克隆。后者仍是列表物化的成本。
