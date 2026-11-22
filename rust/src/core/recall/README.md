# `core/recall/` — 已压缩历史召回辅助合成

`core/recall/` 承载已压缩历史召回的纯函数辅助合成逻辑，与父模块 [../recall.rs](../recall.rs) 共同构成确定性召回与可选合成的无 I/O 核心层。

## 架构位置与职责边界

本目录的父模块声明位于 [../recall.rs](../recall.rs)，由 [session/recall.rs](../../session/recall.rs) 与 [session/recall_resume.rs](../../session/recall_resume.rs) 调用：

- **纯函数、零 I/O**：不读取 `Journal`、不调用宿主授权回调、不发起模型采样；所有回执大小边界均基于最终 UTF-8 JSON 编码精确核对（≤ 4096 字节并受父请求剩余窗口约束）。
- **严格校验与保守降级**：辅助合成仅接受正常 `stop`、零工具调用、精确三键（`status` / `answer` / `citations`）、合法枚举（`answered` / `ambiguous`）、非空 `answer` 且去重引文严格属于本次实际候选集合的结果；任何格式/预算不合格均降级为 `synthesis: "unavailable"` + 原文证据 + 空引文 + `answer: null`。

## 文件说明

| 文件 | 功能说明 |
|---|---|
| [../recall.rs](../recall.rs) | 父模块声明与确定性召回实现：系统 `recall` schema 识别、参数形状校验、域分离稳定引用、`omit_system_recall` 系统 `recall` 混合批剔除、`recall_candidate_messages` 合成候选闭包还原（定位落在打断说明上为 `corrupt-session`）、闭合语料单元（跳过打断说明；传入 `records` 时共用 `omit_system_recall` 过滤）、UTF-8 码点边界精读分页、词法检索与证据摘录页组装 |
| [synthesis.rs](synthesis.rs) | 实现 `purpose = "recall"` 辅助合成固定提示词与候选窗口组装（`build_recall_synthesis_messages`）、父窗口空间预检（`has_parent_synthesis_room`）、全部候选定位持久化构造（`recall_candidate_locators`）、输出严格校验（`validate_synthesis_result`）以及 `skipped` / 合成 / `unavailable` 降级回执装页（`build_skipped_receipt`、`build_recall_receipt`） |
