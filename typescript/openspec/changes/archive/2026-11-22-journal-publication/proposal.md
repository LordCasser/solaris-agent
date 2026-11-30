# Journal 派生发布（片 3：发布但不切读路径）

## Why

片 0 冷开测量协议判定触发 T6（并列绝对门：形状 R 合并样本 E1 p95=272.3ms>250ms，2B 的 E1 约 95.4% 落在全量 dense 重放 S2+S3，见 `docs/reviews/t6-cold-open-probe-results-2026-11-16.md`）。按合并切片表从片 3 起实施：先让 journal 写路径记录每批物理偏移与逻辑值摘要，并在推进条件到达时发布派生索引生成文件与 manifest，为片 4 的「hydrate + 尾部」快速路径提供已验证前沿。本片 `open` 读取路径完全不变——manifest 存在时也必须走现有 dense 重放，因此公开读与索引有无逐字节无关。行为规范依据 grok 指南 §5.1/5.2/5.3 与 sol 指南 §6/§7；容器形态按双裁决 D1 取「不可变生成文件 + 小 manifest」（内容寻址 `g/<gen>.idx`，无第二恢复边界、无自建 compaction），不写 inode，stat 只作快速失配信号，命中必验前沿行 digest（D3）。

## What Changes

- 新增 `storage/journalIndex.ts`：承载派生索引格式与读写校验——每批一行 `{seq, offset, length, lineDigest, ids}`（id → 逻辑 value 的 canonical JSON sha256）；manifest 绑四样（session 身份 channel+sessionId+初始化提交摘要、物理前沿 frontierSeq/offset/lineDigest+sizeAtPublish/mtimeNs/ctimeNs、索引身份生成文件 sha256 与字节数、校验身份族名称+stateDigest 折叠摘要）；源状态判定表（size>frontier 尾部候选 / size==frontier+mtime 同空尾 / mtime·ctime 异拒绝 / 前沿越界或前沿行摘要不符废弃 / 生成文件缺失·摘要不符·格式坏·state 折叠不符·版本不识废弃）；发布写序列（生成文件 wx+fsync → fsync `g/` 目录 → `manifest.json.tmp`+fsync → 同目录 rename → fsync 目录 → 退役孤儿生成）。校验逻辑本片实现并由测试调用；快速路径 hydrate 留给片 4。
- `storage/journal.ts` 写路径增加派生发布：`append`/`repairTail` 在 `writeAll+fsync` 成功并 `remember` 之后把该批偏移/长度/行摘要/每 id 值摘要记入写者内存（进程局部状态，不是第二权威）；达到推进条件（未发布字节 ≥1MiB 或未发布批数 ≥128，先到为准）发布一次；`close` 时尾部非空则尝试发布一次，失败保持旧 manifest 且不升级错误类型；faulted 之后不发布，发布失败不改变 append 的成功语义。新增 `requestForcedPublication()` 钩子与 TODO 注释：rewind/转换提交无视阈值强制发布，本片尚无调用方，片 5 接管。`open`/`load` 的重放、尾修、损坏分级、faulted 规则零改动；load 仅做一次轻量 manifest 观察（不验生成文件、不比 stat 信号）用于写侧未发布字节记账，不改变任何读取。
- `server/agentServer.ts` 仅 `clearSessionFiles` 一处：删除 session 时一并清理 `<stem>.index/`（同 id 重建是新对象，不得继承旧派生物）。
- 读取校验设计保留 cut 语义：索引先行行只受已验证 frontier 约束（生成文件中超出 frontier.seq 的行参与内容摘要但不进入 state 折叠），本片由「open 永远 dense」天然满足。

## Impact

- 无公开 API、JSONL 形状或错误码变化；`snapshot`/`versions`/`sharedSnapshot`/`firstCommitSeq`、session 公开端点与 `corrupt-session`/`storage-failed` 语义全部不变。包版本保持 0.1.0；`.index/` 格式是语言内部派生物，不进根 README schema 表，不递增任何 schema 版本。
- 不动根 spec 与共同合同：timeline-branches 的 MAY 条款允许派生索引；本片不改变「历史正文何时校验」「损坏何时可见」等可观察语义，故不触发根 change。
- Tier 3 理由：新增持久化派生发布面与崩溃面（canonical→index→manifest 三段顺序、rename 两侧窗口、孤儿生成、同参重试找回原回执），按验收要求以真实子进程强制退出验证，不冒充受控 mock。
