# `core/recall/` — 闭合单元坐标精读与词法召回纯函数层

`core/recall/` 提供基于 Layer 4 `CompactionView` 的确定性历史召回与可选辅助合成纯函数层，支持 0 模型调用按 `[startUnitId, endUnitId]` 精确坐标拉取被折叠的历史原文，以及按关键字词法分页检索。

## 架构位置与职责边界

本模块位于 [core/](../README.md) 内，被 [core/execution/turnDriver.ts](../execution/turnDriver.ts) 的内置 `recall_context` 工具调用：

- **纯函数与零 I/O**：不直接操作 `Journal`、不发起网络请求；所有记录快照与可选辅助合成采样均由调用方执行。
- **0 模型调用精读优先**：针对 `CompactionView` 中标记为 `compact` 的闭合单元跨度，模型可直接传入 `{ startUnitId, endUnitId }`（或 `{ ref, offset?, limit? }`）按坐标精确还原底层完整原始消息文本，零额外模型开销。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [recall.ts](recall.ts) | 定义 `recall_context` 参数校验（支持 `startUnitId`/`endUnitId` 单元跨度坐标精读、`ref` 引用分页与 `query`/`cursor` 词法检索）、多代递进压缩语料展开与有界回执格式化 |
| [synthesis.ts](synthesis.ts) | 可选 `recall: { synthesis: true }` 辅助合成：候选窗口组装、严格 JSON 输出校验（`validateSynthesisResult`）及 `answered`/`ambiguous`/`skipped`/`unavailable` 回执打包 |
