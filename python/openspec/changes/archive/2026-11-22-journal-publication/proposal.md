# Journal 派生发布与 hydrate 冷开

## Why

loop / generation 冷开仍整文件重放,并把已闭合的外置正文读进内存。rewind 的四记录批次也只留在未发布尾,进程死后前沿停在切点之前。JSONL 仍是唯一权威;`<stem>.index/` 只是可重建的派生。共同合同、公开签名、JSONL 形状、错误码和包版本都不改。行为对齐已验收的 TypeScript T6 片 3–5,见 [journal-read-index-t6](../../../../typescript/openspec/changes/journal-read-index-t6/tasks.md) 与 [storage README 的派生发布节](../../../../typescript/src/storage/README.md)。

## What Changes

- `storage/journal_index.py` 写内容寻址代文件和唯一替换的 `manifest.json`。manifest 绑定会话身份(含首行摘要)、物理前沿(seq/offset/行摘要/size 与 mtime_ns/ctime_ns)、索引身份、`journal-dense-v1` 状态折叠。不记录 inode。分类表与 TypeScript 相同:不匹配则整份废弃,不拿局部当权威。
- 发布顺序是规范日志行 fsync 之后:代文件写并 fsync、`g/` 目录 fsync、`manifest.json.tmp` fsync、同目录原子改名、索引目录 fsync,再删掉无引用的代文件。未发布字节 ≥1MiB 或未发布批 ≥128 时发布;`close()` 对非空尾再试一次。失败保留旧 manifest,不改变 append 成功,不升级错误类型。faulted 不发布。
- loop / generation 在 manifest 通过完整校验时不重放已发布前缀。`records` 在恢复窗口按摘要核对过的物理值迭代;公开读按行物化,并用发布时的 value digest 核对,不一致则整份回退 dense。未发布尾仍走现有 dense 解码和尾修,尾修先于 manifest 判断。interactive / workflow 冷开保持 dense。
- `session/branches.py` 在 rewind 四记录批次提交前调用 `Journal.request_forced_publication()`。幂等 replay 不调用,不追加,不发布。发布失败不回滚已提交的 rewind。前沿只是物化边界,current 与分支归属仍只来自日志记录。
- `session/session.py` 的恢复仍采用 input/turn/call/inbox。interactive / workflow 在打开时认领委派 child;generation / loop 冷开不认领,也不为子会话索引做全量 snapshot。loop 在 recover / cancel 真正处置 child 时才重建载体。
- 日志含 `deleted` 时,`Journal.close()` 删掉 `<stem>.index/`,同 id 重建不继承旧派生。

## Impact

- 无公开 API、JSONL 形状或错误码变化。包版本保持 0.1.0。不动根 spec,也不改 TypeScript / Rust。
- 派生索引不是权威。sidecar 损坏、摘要不符、代文件缺失都回退到与从未有索引相同的 dense 结果;日志本身损坏时两条路径同一错误类。
- generation / loop 冷开即使含 `conversation:child:` 也不为子会话索引做全量 snapshot,不读已闭合正文。该索引只在 loop 的 recover / cancel 真正处置 child 时构建;interactive / workflow 仍在打开时认领,且这两类冷开保持 dense。
