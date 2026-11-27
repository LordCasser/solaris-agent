# `recall/` — 已压缩历史的确定性召回与辅助合成纯函数层

纯函数层。会话负责选定唯一已采用范围、复核当前读取权、检查配额并执行采样。本目录不读 Journal、不授权、不采样。

## 架构位置

位于 [core/](../README.md) 内，被 [execution/compaction.ts](../execution/compaction.ts) 在首次采用时写入工具声明与用法提示，被 [tool/batch.ts](../tool/batch.ts) 识别为串行系统工具，被 [session/recall.ts](../../session/recall.ts) 与 [session/recallResume.ts](../../session/recallResume.ts) 用于参数、引用、分页、词法检索、辅助合成提示词组装、输出校验和回执打包。

## 当前行为

- 只接受 `{query,cursor?}` 或 `{ref,offset?,limit?}`。
- 引用是会话实例、分支、conversation、adoption 与原消息 ID 的域分离摘要，本身不授权。
- 精读按公开正文的 UTF-8 字节偏移切页，成功回执不超过 4096 字节。
- 查询从新到旧，每页至多 128 个完整单元、至多 4 条证据；未查完返回可原样续交的 `partial.next`。传入记录时，语料先去掉能按冻结 schema 证明的系统 `recall` 调用和回执，并去掉 `kind: interrupt` 的打断说明；同名历史业务工具、无法证明身份的调用，以及未传记录的调用保持原样。成功合成回执的候选定位可由 `recallCandidateMessages` 在同一提交上还原，定位本身不授权；指向打断说明的候选是损坏。
- 宿主启用 `recall: {synthesis: true}` 时，`synthesis.ts` 负责父窗口最小回执空间检查、按冻结模型输入/输出限额裁剪候选窗口与固定引用指令组装、严格 JSON 输出校验（正常结束、零工具、枚举 `answered|ambiguous`、非空 `answer`、无重复且属于实际候选的 `citations`）以及 `answered`/`ambiguous`/`skipped`/`unavailable` 回执打包。

## 文件

| 文件 | 功能 |
|---|---|
| [recall.ts](recall.ts) | 参数校验、引用、语料单元、精读分页、词法查询窗口（`scanRecallQuery`）、评分与查询页（`searchRecallQuery`、`recallQuery`）。回执重读复用相同游标和扫描窗口来复核原材料，该步骤无需重新评分 |
| [synthesis.ts](synthesis.ts) | 辅助合成固定指令与候选窗口组装、严格输出校验（`validateSynthesisResult`）、候选定位提取（`recallCandidateLocators`）及 `skipped`/`answered`/`ambiguous`/`unavailable` 回执打包 |
