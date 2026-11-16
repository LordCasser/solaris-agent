# Journal 派生发布（Rust）

## Why

TypeScript 已落地 T6 片 3–5：写侧发布可重建的 `<stem>.index/`，loop/generation 冷开走 hydrate，rewind 同代强制发布。Rust 的公开读、JSONL 字节和错误分类必须与没有索引时逐值一致。这是语言内部实现，不改共同合同，包版本保持 0.1.0。

## What Changes

- `storage/journal_index.rs`：生成文件 `g/<sha256>.idx` 每批一行 `{seq,offset,length,digest,ids}`；manifest 绑定 session 身份、物理前沿、索引身份和 `journal-dense-v1` state digest。不写 inode。mtime/ctime 只在长度等于前沿时作为失配信号。分类失败整份拒绝，不给部分权威。
- `Journal` 写侧：canonical `sync_all` 成功后记账。未发布 ≥1MiB 或 ≥128 批（先到为准）时按 canonical → 生成文件 → manifest rename 发布。`close` 发布剩余尾部，失败留下旧 manifest，不成为新的 close 错误。faulted 不发布。发布失败不改变 append 成功语义。
- hydrate 只给 loop/generation，且 manifest 全部分类通过。已发布前缀不在打开时重放 codec；最新 `workflow` 记录在打开时解码（缺其正文则打开失败）。公开 `snapshot`/`versions` 第一次要逻辑值时整份解码并对账 value digest，对不上整份回退 dense。未发布尾部、interactive、workflow 以及任何拒绝原因都走原来的 dense 重放。每次 load 只观察索引源一次。
- `Session::rewind` 在幂等重放之后、四条控制记录追加之前请求强制发布。`clear_session_files` 同时删除 `<stem>.index/`。

## Impact

- 无公开 API、JSONL 形状或错误码变化。`.index/` 不进根 schema 表。
- 崩溃窗口用真实子进程 SIGKILL：journal 已 fsync、生成文件已写、manifest 已 rename。
