# 提示词组装：从文案去重到请求准入与历史兼容

固定 HEAD：`571902028a75c64c1d767f4ae5fd099485f0ddf0`。本文核对提交 parent diff、现态代码和测试断言；未运行上游测试。它补充上下文/压缩专题，关注提示词的工程边界。下面“代价/启发”若非原决策文档明述，标为分析推论。

## P-01：插件拥有能力，却由部署 YAML 手写能力说明

### 原问题与修复

[f256f3961d](https://github.com/deepseek-ai/deepseek-harness/commit/f256f3961d834391ac1210d8d84d7211221339a0)（2026-07-05）的提交正文逐项说明：模型路由已知道model，但旧组装接口无法传每个Agent的事实；tool指导复制在不同部署persona；persona在工具指导后额外拼接，形成第二条组装路径；fork与spawn工具共用错误描述，靠部署文字补救。

修复引入AssembleContext和variable registry，将persona纳入section路径，把单工具语义留在description，跨调用习惯留在工具包自己的section。Subagent描述由provider是否继承上下文等能力派生，避免换provider后说法不变。

### 证据与现态

- 原始决策：[.agents/notes/implemented/architecture/2026-07-05-prompt-variables-and-tool-guidance-ownership.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/architecture/2026-07-05-prompt-variables-and-tool-guidance-ownership.md)。
- 实现：[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L41-L129)、[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L614-L688)。
- 该决策文档后来持续更新，不可把HEAD全文都认作7月5日原稿；原始引入范围必须读上述commit的parent diff。

### 代价与推论

每条提示词事实有一个owner，减少漂移，却增加了provider上下文、注册冲突、排序与依赖生命周期的合同。能力包必须同时承担“代码行为”和“如何正确向模型描述”的维护责任。它不是把所有字符串丢进一个万能模板即可。

## P-02：严格模板插值误伤生成的 SDK 文档

[96a1749db6](https://github.com/deepseek-ai/deepseek-harness/commit/96a1749db6cc0c6912ce90204ac46cb01085e009)（2026-09-09）修复工具description/schema里本来属于用户领域的 `{{item}}`、`{{model}}` 被再次当系统变量解析的问题：有的引用报错，有的意外替换成实际模型名。

修复在PromptSection/AssembledSection携带interpolate标志；renderPrompt对false保留字面文本；ToolRuntime.sdkSection明确禁用插值。并非放松所有模板校验，手写模板仍严格校验未知/未定义/错误引用。

- 现态render：[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L280-L336)。
- SDK贡献：[packages/core/tools/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/src/index.ts)，符号sdkSection。
- 真实回归：[packages/core/tools/tests/ptc.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/tools/tests/ptc.spec.ts)，`preserves literal braces` 在引入提交中覆盖TypeScript/Python与ptc/both；当前HEAD保留ptc的两种语言测试，并另有拒绝both模式的测试，不能把历史both支持描述为当前能力。相关断言验证description和SDK原文保留，且不出现actual-model替换。

**工程启发（推论）**：需要区分模板、已解析值、生成文档三个数据阶段；不要让同一种string在每层都被重新解释。interpolate=false是来源标志，不是XSS/Prompt Injection等安全净化。

## P-03：组装时的事实，到真正发送时已经过期

[9c679b21f4](https://github.com/deepseek-ai/deepseek-harness/commit/9c679b21f491af8fd2fa1ce8a9c9d7819650ee24)（commit时间2026-10-06）在prepareRequest之后新增refreshContext。原因是pre-step或prepare过程可改变工作目录/运行状态，模型最终请求不能仍使用早先的runtime-context快照。

修复不是重跑全部插件：只刷新已经接纳的registered runtime事实；仅waterfall贡献的context保留已接纳值；sections/tools/interpolation variables保持原assembly，不重新跑provider或waterfall。当前suppression可去掉optional贡献，required注册则可恢复。接纳时用新snapshot替换旧owned位置且只写一次；取消检查在提交pending用户/系统输入之前。

- 实现：[packages/core/system-prompt/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/system-prompt/src/index.ts#L573-L603)，refreshContext；[packages/core/agent-loop/src/agent.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/src/agent.ts#L400-L455)。
- 回归：[packages/core/agent-loop/tests/loop.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/core/agent-loop/tests/loop.spec.ts#L810-L877)验证“接纳位置更新一次”“suppression生效”“刷新provider取消则无请求且不落pending system/user”；同文件后续覆盖retry不重复user batch。
- 工作目录端到端：[packages/session/working-directory/tests/admission.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/session/working-directory/tests/admission.spec.ts)。

**取舍**：保留 sections、tools 与 interpolation variables 的已接纳 assembly，只让明确可刷新的事实更新；这并不冻结实际权限政策，执行时仍可能检查当前政策；代价是必须标清“accepted assembly”和“admission-time fact”，并为retry/compaction重新接纳设置规则。不是所有provider都能任意重复求值，也不是缓存快照越早越好。

## P-04：换端口/checkout也改system prompt，破坏长会话兼容

[36779dcf09](https://github.com/deepseek-ai/deepseek-harness/commit/36779dcf0998674d6d5bfa74a2cace01a501b2db)（2026-10-11）把checkout路径与Web URL移入harness-dev-context的runtime context，并保留无值的稳定指导。作者决策记录指出旧prompt头变化与历史thinking前缀兼容问题，不能仅当一个减少token的微优化。

更难的是存量会话：直接删除旧system中的路径/URL，同样会在升级时改写历史。实现通过session projection识别已经接纳的两段legacy完整段落，逐字保留；新的Current运行上下文提供实际路径/URL。明确只保护这些段落，不冻结全部system prompt。

- 作者分析/替代方案：[.agents/notes/implemented/bug-fix/2026-10-11-process-specific-prompt-values-in-runtime-context.md](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/.agents/notes/implemented/bug-fix/2026-10-11-process-specific-prompt-values-in-runtime-context.md)。
- 实现：[packages/context/harness-dev-context/src/index.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/context/harness-dev-context/src/index.ts#L53-L165)，legacyParagraph、foldLegacyPrompt及贡献注册。
- 回归：[packages/context/harness-dev-context/tests/harness-dev-context.spec.ts](https://github.com/deepseek-ai/deepseek-harness/blob/571902028a75c64c1d767f4ae5fd099485f0ddf0/packages/context/harness-dev-context/tests/harness-dev-context.spec.ts#L133-L230)，两种system更新能力、跨端口恢复、series consolidation、近似文本不误匹配、新会话无进程值。

### 作者明述的取舍

冻结整个system会阻止plan/skills/工具指导的合法改变；让provider丢掉历史thinking会损失信息且绑定单vendor；直接同步扫描历史被投影架构约束拒绝。最终选择小范围兼容projection。

代价：旧会话会长期保留旧段落中的旧值，需要后面的Current上下文纠正；只有这两段获得保护。切换到未含修复的旧版本仍可能重写头。此处没有证明所有版本或所有provider都保持缓存。

## P-05：取消/压缩不是单纯清空文本

P-03的admission语义与压缩重建交织：被替换掉的runtime-context需要重新投影，但用户输入不能因为重试再次接纳。详见[计量与压缩专题](context-and-compaction.md)的同step retry和context恢复链。

模型输入必须能由日志还原、上下文计量必须以实际接纳请求为锚点；它们是同一条请求边界上的两份合同。插件化让不同owner都能影响这条边界，因此需要确定哪个阶段可变、何时记录、失败后谁保留事实。

## 从案例中可观察到的工程亮点（不构成项目方案）

1. 贡献按稳定指导、已选择能力schema/语义、可刷新运行事实区分，便于为不同变化规定不同边界。
2. 在明确admission边界采样动态事实，让请求输入具有可解释的时点；代价是必须定义重试和接纳规则。
3. 生成文本与模板分开解释，避免同一字符串被递归或跨层误替换。
4. owner、scope、稳定key、排序与来源使贡献可追踪，但同时引入冲突和卸载合同。
5. 小范围历史兼容projection保留当时已接纳输入；代价是旧表达与新运行事实可能同时存在。
6. 缓存是受provider协议与序列化约束的收益，不能仅从section分层推导命中率；本轮没有缓存实测。
