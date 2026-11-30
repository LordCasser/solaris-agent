# Tasks

- [x] 代文件与 manifest 的发布顺序、1MiB/128 批阈值、`close()` 补发布、失败保留旧 manifest、faulted 不发布。
- [x] 打开时完整分类一次。loop / generation 接受则 hydrate,其余 dense。value digest 不符整份回退。尾修先于 manifest 判断。
- [x] rewind 提交前强制发布;replay 不发布;发布失败不回滚;崩溃窗口在 rename 两侧各一次,回执只出现一次。
- [x] `deleted` 关闭时删掉 `<stem>.index/`。
- [x] 对照 dense:公开读一致、随机序列、覆盖缺失不是损坏、损坏矩阵同类拒绝、闭合正文冷开不读、缺必需正文仍失败、interactive 保持 dense。
- [x] `storage/README.md` 与本 change 同步。不改根 spec,不改包版本。
- [x] generation/loop 冷开即使日志含 `conversation:child:` 也不为子会话索引做全量 snapshot,打开期不读已闭合正文。loop 在 recover/cancel 真正处置 child 时才重建载体。差分与驻留覆盖含 child 记录的 generation 会话。
- [x] 语言 `native-runtime` 的存储条款已同步为允许可重建、非权威的派生读索引;canonical JSONL 仍是唯一权威,失配整体回退 dense。
