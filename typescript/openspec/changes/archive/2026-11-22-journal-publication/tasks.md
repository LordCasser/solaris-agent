# Tasks

- [x] `storage/journalIndex.ts`：行格式（seq/offset/length/lineDigest/每 id valueDigest）、manifest 绑四样、`serializeRows`/`parseGeneration`、`valueDigestOf`/`foldStateDigest`/`stateDigestOfRecords` 折叠定义。
- [x] 源状态判定表 `classifySource`：完整校验（生成文件摘要、cut 对齐、state 折叠）与轻量校验（写侧记账用，不验生成文件、不比 stat 信号）两条入口；废弃一律整体拒绝并回退 dense。
- [x] 发布写序列 `writeGenerationFile`/`publishManifestFile`/`cleanupGenerations`：生成文件内容寻址 `wx`、fsync 文件与目录、tmp→rename→fsync 目录、孤儿退役。
- [x] `journal.ts`：`append`/`repairTail` 记录待发布行；1MiB/128 批推进与 `requestForcedPublication()` 片 5 钩子（rewind 接线见片 5）；`close` 尾部发布一次；faulted 不发布、发布失败不改变 append 语义；`load` 末尾一次轻量索引观察，重放与尾修规则零改动。
- [x] `agentServer.ts` `clearSessionFiles` 清理 `<stem>.index/`。
- [x] 测试 `test/journal-publication.test.ts`：有无/损坏/缺失索引公开读逐字节相同；源状态判定表逐行；尾部上界 1MiB+1 批；钩子强制发布；faulted 不发布；一次 load 单次索引观察；stateDigest 失配检出与再对齐；cut 过滤；三个真实子进程 kill 窗口（journal fsync 后索引写前、生成文件写后 rename 前、rename 后返回前）；deleteSession 清理。
- [x] `storage/README.md` 同步派生发布能力与 `journalIndex.ts` 文件介绍。
- [x] 全量 `cd typescript && PATH=/opt/homebrew/bin:$PATH npm test` 全绿（≥2605 基线 + 新增 22 项）。
- [x] 片 4：manifest 通过完整分类的 loop/generation 打开走 hydrate（已发布前缀按需物化，未发布尾部 dense）；失配整体回退。`Session.adoptInputs` 只物化 `input:` 记录。
- [x] `test/journal-hydrate.test.ts`：dense 差分、损坏矩阵、covered miss、尾部正文、驻留、interactive 仍 dense。
- [x] 真实 journal 复测（`cold-open-probe` 片 4 臂，5 对）：B dense E1 中位 140.7ms → hydrate 12.4ms；2B 270.2ms → 16.6ms；hydrate 臂 replay 段为 0，分类为 `accept` 尾部候选。探针 worker 在注册 `test()` 之前退出，避免 Node 26 直接执行测试文件时递归 spawn。
- [x] 片 5：`timeline.fork` 在 rewind 四记录批次提交前调用 `requestForcedPublication()`。幂等 `replay` 不置位、不提交、不发布。发布失败不回滚 canonical rewind，不升级错误。interactive/workflow 冷开仍 dense；manifest 前沿不是 current/分支权威。
- [x] `test/rewind-publication.test.ts` 与 `test/fixtures/rewind-publication-child.ts`：前沿覆盖 rewind 批次且 stateDigest 与 records 折叠一致；空分支 B 与 A 共 head、不并入 A 的 point 归属；冷开同 operationId 回放零写入，冲突码保持 `rewind-id-conflict`/`stale-branch`/`rewind-busy`；发布失败保留旧 manifest；丢弃的 A4 正文不进生成文件，workflow 缺正文仍 `corrupt-session`；interactive 冷开仍 dense；两个真实 SIGKILL 窗口（fsync 后 rename 前旧 manifest + 尾部恰好一次回执，rename 后新前沿且不二次执行）。
- [x] 片 5 复测 `cold-open-probe` 片 4 臂（5 对）：B dense E1 中位 136.8ms → hydrate 12.8ms；2B 265.1ms → 15.9ms；hydrate replay 0，分类 `accept`。
- [x] 语言 `native-runtime` 的存储条款已同步为允许可重建、非权威的派生读索引；canonical JSONL 仍是唯一权威，失配整体回退 dense。
