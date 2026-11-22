# 同轮原位打断（G 波，待实施）

## Why

分析人员在慢模型生成回答时纠正调查条件，希望立即停掉这次采样，保留同一主轮已取回的证据及仍在工作的子调查。I-03a 的 `steer` 等待安全边界，I-03b 的 `interruptAndSend` 会停止整轮并开启下一轮。交付规划单列了这项需求，沿用 I-01 的持续主对话、I-02 的可观察性、C-02 的当前授权、C-05 的显式恢复与 C-07 的预算约束。[交互 PRD](../../../docs/prd/interactive.md) · [交付裁定](../../../docs/prd/delivery-plan.md) · [基础服务 PRD](../../../docs/prd/core-service.md)

Sol 主张用精确 `turnId`、持久 `pending` 和旧 attempt 失效决定实现同轮续采。Neon 主张等慢模型与存活子调查的实际痛点，理由是第四种投递态会引入流排空、取消、工具配对与崩溃恢复的竞争。架构裁定纳入 G 波，排在 E 波附件交接与 F 波空闲压缩之后、整组最后实施。Grow 的同一可见轮内采样抢占与排空为对照，Solaris 的接纳和恢复以自己的持久提交为准。[投递状态设计 §5.1.1](../../../docs/design/runtime/05-conversations.md#511-submission-与-turn) · [Grow 采样对照 §0](../../../docs/research/grow/control-and-sideband.md)

## What Changes

- `interactive` 主对话在现有 `submit` 输入面接收 `{mode:'interrupt', turnId}`，通道视图公布 `capabilities.interruptInTurn`。入口在宿主回调前固定目标。主 `answer` 从实际开始采样到持久提交裁决均可打断，包含传输已结束、结果待提交的间隙。
- 接纳批写入 `pending`、精确 attempt 的失效决定、已观测计量和连续物理消息槽中的打断说明。提交后只取消该次采样、封住迟到结果并有限排空；旧 attempt 结算为 `cancelled`。公开页与 watch 从物理槽投影说明，供模型、摘要、召回和压缩使用的历史排除该槽。
- 原轮先消费合法子来信，再按物理接纳序一次认领有效打断与截点前 steer。只有已纳入输入收紧全树期限，打断单独过期仍续采。interactive 公开宿主 `limits.maxModelCalls` 上限，允许配置层开放共享额度；新逻辑 answer 冻结时与 child 争用原树名额。整轮停止在认领前令打断丢弃，在认领后成为共享终态。
- 冷开只读。显式 `recover` 区分未认领、已认领未冻结、已冻结零 attempt 和已登记无结果。分别续行认领、冻结、以原 `requestRef` 首次派发或按 `result-unknown` 收尾；执行入口授权被拒时不写未知结果。成功批私存有序工具候选，已存结果可继续声明与配对。

范围限于主 `answer` 的采样控制。工具抢占、子轮或辅助采样抢占、新的授权动作、打断能力的独立宿主开关、后台自动恢复均在本项范围外。

## Impact

| 共同 schema | 交付时的变动 |
|---|---|
| [interactive-channel](specs/interactive-channel/spec.md) | 新输入模式、错误、采样资格、同轮认领与能力声明；合并 F 波的 `manualCompact` 条款。 |
| [session-service](specs/session-service/spec.md) | `InputView.delivery` 增加 `pending`，消息页增加可识别的运行时说明，明确活动与显式恢复边界。 |
| [usage-statistics](specs/usage-statistics/spec.md) | 明确局部取消、同轮输入范围与不完整计量；沿用 `interactive-turn/answer` 及既有计数结构。 |
| [timeline-branches](specs/timeline-branches/spec.md) | 明确打断绑定的路径、说明的固定位置、忙时拒绝 rewind 与分叉继承。 |

现有三态投递记录无需迁移。新记录须由理解 `pending` 和失效决定的运行时持有写卷；上线先更新对枚举穷举匹配的客户端，使其识别 `pending` 和打断说明，再按能力位开放入口。已有冻结请求、历史与计量按原身份读取。实施验收后按 0.x 发布规则统筹递增受影响 schema 与三语言包版本、保留旧映射。本项当前只登记提案。[设计与交叉影响](design.md) · [三语言实施、恢复与包消费验收](tasks.md)
