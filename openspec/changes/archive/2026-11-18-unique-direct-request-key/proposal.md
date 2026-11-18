# 直接请求同 key 在途唯一

## Why

下游 skynet 在 workflow 同一次 `advance` 内以 `request(key, configuration, material)` 做多模型并行研判（不同 key = 不同模型）。三模型交叉审查（架构师 + grok-4.7 + gpt-6.1-sol，2026-11-18）确认了一个真实可达的幂等竞态：

- 稳定 key 缓存只在采样完成时与成功 attempt 同批提交（Rust `commit_sample`、TS `sampleDirect`、Python `_sample`），因此**在途期间缓存不存在**；
- 三语言 `request()` 入口均只查完成缓存、不做同 key 在途登记（对照：`investigate()` 自 S7 起有"同 key 在途唯一、第二次外部动作前 `invalid-workflow-call` 拒绝"的合同与实现）；
- 宿主在 `join!` / `Promise.all` / `asyncio.gather` 的 key 列表里写重 key（一次重构即引入）时，两个同 key 调用都派发：**双倍计费**、两个调用各得正文、后提交者静默覆盖前者缓存条目，无任何错误表面化。

根 spec「稳定调用与检查点」要求"流程 SHALL 以稳定 key 找回已经创建的直接模型请求"——同 key 并发重复违背的正是这条意图。S7 设计决定"不将正在等待的直接 request 一并改成禁止 save"只涉及 save 门，从未决定允许重复采样。顺序路径没有洞：成功走缓存、已判定失败（`failed` + code，`stop-unknown` 不算判定）按原身份重放。

三位评审一致裁定**做**（分歧仅在 schema 升版，见 design 的评估与裁定）。仅记录使用约束不足以堵住静默双计费。

## What Changes

- 三语言 `WorkflowContext.request()` 增加本次 invocation 内的直接请求在途 key 集合：重复同 key 调用在配置解析、缓存查找与任何宿主回调/外部派发之前以 `invalid-workflow-call` 拒绝；原调用完成后（成功或失败）key 释放，后续顺序调用行为不变（缓存命中 / 判定重放）。
- 该集合**独立于调查在途集合**：不阻塞 `save`/`finish`，不参与 advance 返回时的在途裁决与 close 记账，`request` 与 `investigate` 使用同一 key 字符串互不干涉（不同持久存储）。
- 不同 key 的并发 `request()` 行为不变（真并行，各自独立冻结请求、attempt 与预算身份）。
- 根合同：workflow-channel 新增一条 Requirement（见 specs delta）；不改变任何持久数据结构、字段含义或卷可读性。

## Impact

- 公开行为变化：以前会双采样双计费的同 key 并发调用，现在第二条被拒绝——新公开保证，属 0.x 新增公开能力。
- 版本：下次正式发布时三语言包统一递增至 **`0.2.0`**（整体版本同步）；树内版本字段、README 映射与 CHANGELOG 按发布流程在正式发布时一次性同步，本 change 先行登记目标版本。
- schema：`workflow-channel` 随 0.2.0 发布升 `0.2.0`。**更正（2026-11-19 发布评审）**：本 change 初步裁定"维持 `0.1.0`"过窄——版本合同（multilanguage-sdk「共同数据契约显式版本化」）明文"共同结构**或语义**变化 SHALL 更新受影响的 schema 版本"，本 change 的公开行为语义变更与同期 workflow 期限声明 change 的合同变化由同一 `workflow-channel@0.2.0` 覆盖。
- 受影响文档：根 spec（本 change delta）、三语言 workflow 模块 README、[实现矩阵](../../../docs/implementation-matrix.md)。
- 验证等级 Tier 2：公开契约行为，经各语言真实入口覆盖主路径与边界（见 tasks）。
