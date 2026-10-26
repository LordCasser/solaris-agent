## Context

P1 已有完整输入预算检查、conversation 历史、冻结请求、sampler、attempt、取消和恢复。W-05 在这些记录上增加一次阻塞摘要，不另建执行运行时。合同依据为[第 8 章](../../../../docs/design/runtime/08-context-budget.md)、[执行边界](../../../../docs/design/runtime/11-execution-boundaries.md)、[对话停止与恢复](../../../../docs/design/runtime/05-conversations.md)及[上下文组装](../../../../docs/design/runtime/15-context.md)。

## Goals / Non-Goals

当 conversation 请求输入达到硬预算，或 endpoint 明确报告 context-overflow 时，允许在原请求仍有发送额度且期限有效的条件下摘要闭合历史前缀。摘要不合格或替换后仍超限，原上下文保持有效并按预算错误收尾。

本设计不改变 generation 的超限失败语义；generation 配置可声明同一预算字段，但阻塞压缩只处理有 conversation 历史的主请求。手动及提前压缩、权限分类、skills、动态材料准备、缓存策略和业务数据接入不属于本 change。

## Decisions

1. **预算属于锁定模型配置。** `GenerationConfig.generate.context` 支持 `headroomTokens` 和 `keepRecentTokens`，conversation role 复用该配置。每个角色按 `B = contextTokens - maxOutputTokens - headroomTokens` 计算可用输入预算，要求 `0 < keepRecentTokens < B`；缺省近期保留量为 `floor(B * 0.25)`。估算值 `P < B` 才允许发起主请求。

2. **阻塞机会属于冻结主请求。** 在发送前发现 `P >= B`，或收到明确的 context-overflow 后，core 检查原请求剩余额度并持久化 `compactionAttempted`。该请求位置至多压缩一次，恢复不重置标记。摘要请求使用独立 `requestRef` 和 `purpose: summary`，复用现有 `sample`，无 tools/tool_choice，使用相同 endpoint/model 和原 deadline，最多两次 attempt。主请求保留至少一次发送额度；摘要额度不计入主请求，替换后的主请求仅继承原剩余额度。

3. **摘要范围是最老的可替换闭合前缀。** `selectRange` 从原 conversation message log 选择范围，不能拆开 assistant 工具调用和对应工具回执。当前 turn 输入、最近完整交互与至少 `keepRecentTokens` 的近期原文不进入选区。没有合法区间时按 context-budget 失败。摘要输入只包含范围内已有历史，关闭工具执行；摘要自身超预算时直接失败，不再递归摘要。

4. **压缩记录与摘要请求各自保存恢复所需事实。** `compaction:<sourceRef>` 固定 `source`、`summary`、`historyId`、`from`、`to` 和滚动压缩的 `previous`。摘要文本先保存在 `request:<summaryRef>.result`，这只表示候选已持久，不表示上下文已替换。恢复时未结束的摘要沿原 request 和 attempt 继续；已有候选直接复核，不重新采样。

5. **摘要来源只由程序界定。** 摘要引用必须是源范围中存在的 message、tool、input 或附件标识，并以 `[ref:ID]` 形式表达。程序按原消息顺序从不可变 history 和 input 记录重建被替换范围内的已接纳用户输入原文，同时保留 principal、requestId、submissionId、messageId 和 entry 标识；摘要模型不能改写这些原文。范围外消息和当前输入仍按原顺序保留。原始日志不删除，既有冻结 request payload 不改写。

6. **采用先过候选检查，再原子替换。** 摘要须正常结束、非空、无工具调用，且恰有五个完整章节：任务与约束、事实与证据、已完成动作、未决问题、当时的工作位置。引用只能落在源材料登记的标识上。程序对“摘要 + 保留输入原文 + 来源说明”整体检查缩短，并重新估算完整主请求，要求 `P < B`。不合格或仍超限时不重采、不采用。通过后，在同一提交中写入 `compaction.replacement`、源请求 `replacedBy`、替换请求 `replaces`、conversation 的 `compaction` 与当前 `turn.request`。替换请求通过 `History.compaction` 投影摘要，只改变新请求的上下文视图；旧 request 继续引用原历史。

7. **取消与采用按提交顺序生效。** 采用提交检查源 request 仍是当前 turn 请求且未停止。取消先提交时，摘要随源请求取消并有限收尾；迟到摘要结果或错误不能采用、推进或终结后续请求。采用先提交时，摘要保留，后续停止针对已替换请求。进程关闭后，恢复先检查停止与期限，再从原摘要检查点继续；候选已保存时只复核并采用。

## Failure and Recovery

无合法前缀、摘要源超预算、摘要结构或引用无效、替换块未缩短、完整请求仍达到预算、原请求无剩余 attempt 或已过期时，不改变有效历史并以既有 context-budget、取消或 blocked 路径收尾。服务端 overflow 与本地预检查共用同一压缩机会。

取消或 deadline 与候选返回竞争时，持久提交顺序决定结果。原请求已失效的候选和错误只完成有限收尾，不影响 turn 后续请求。重启对未完成摘要沿原 `summaryRef` 继续，对已保存候选不重新调用模型；主请求的原 attempt、deadline 和冻结 payload 均不改写。

## Risks / Trade-offs

估算是完整请求的本地估值，不保证准确复现 provider 的 token 计数。压缩只能删除合法闭合的旧历史前缀，用户原始输入仍须容纳；输入本身过大时仍会失败。结构和引用检查可发现部分格式错误，不能证明摘要语义无损。定向 fixture 只验证本地状态和恢复合同，不证明真实 BYOK 服务行为或估算精度。缓存提示能力没有在本 change 中增加，也不对服务端自动缓存作承诺。
