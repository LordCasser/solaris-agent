# 同一输入归属树内附件显式交接

承接 PRD 的 W-02（有界投影及按片读取）、W-07（受监督父子对话与 `send` 线索投递）、C-02（原材料当前授权）与 C-05（冷恢复），落实[交付规划](../../../docs/prd/delivery-plan.md)中「跨对话附件引用交付」（E 波）的双模型裁定最小闭环。前置依赖已实现的[附件分页续读](../make-artifact-references-readable/proposal.md)（A 波，`p1.` 引用与两道读门）；与[历史召回](../recall-compacted-history/proposal.md)（B 波）共享同一原生产者授权闭包。[工具调查需求](../../../docs/prd/workflow.md) · [基础服务需求](../../../docs/prd/core-service.md)

## Why

受监督子对话执行普通业务工具产生超大结果后，A 波已允许该子对话沿 `p1.` 引用逐页读完自己的展示文本。但当子对话要把这份大结果交给同树父轮（或同树兄弟）继续精读时，现行合同存在两层缺口：

1. **前置谱系缺口（E0）**：在 `conversation-delegation@0.1.0` 下，三语言 `conversation_message(mode="send")` 写入的收件记录与已消费内部消息只持久化粗粒度 `sources[]`，未携带发送方单条工具调用的原生产者 `callRef` 定位及 `prepared` 谱系。在 B 波里程碑验收中已确认：若仅撤销发送方某条具体 `prepared` 资源的读取权而保留其 `sources` 标签，经 `send` 转交的材料无法按单资源 `prepared` 粒度拦截。
2. **显式交接缺口（E1）**：现行 `timeline-branches` 合同将 `read_artifact` 严格限制于目标 conversation 自身的已提交调用。子对话即使在 `send` 正文中转贴 `p1.` 文本，父轮调用 `read_artifact` 仍因跨对话不可寻址而失败；若子对话被迫把长正文切段抄送或在父轮重跑业务工具，既会放大上下文与重复产生外部副作用，也丢失原生产者的受信归属。

## What Changes

- **E0（补齐 `send` 的原生产者谱系持久化）**：扩展内部 `send` 的投递与消费记录，在继续冻结 `sources[]` 的同时持久化发送方实际转交材料涉及的原生产者 `callRef` 定位与冻结来源；旧版本无该字段的历史 `inbox:` 与已消费内部消息按原 `sources[]` 语义向后兼容读取。消费、后续模型出站、W-05 压缩摘要、公开历史、宿主事实读取与再次 `ask`/`send` 转发均按原生产者 `prepared` 资源与冻结来源复核当前 `read`，撤权后零交付。
- **E1（同树 `send` 显式附件交接与父轮续读）**：在 `conversation_message(mode="send")` 增加可选显式字段 `artifactRef`（首版每条 `send` 至多交接一个 `p1.` 引用；`mode="ask"` 禁止携带）。仅接受同一 session、同一分支路径、同一输入归属树内、对发送方自身已可达的已闭合调用所发布的 `p1.` 引用；跨树、跨输入、跨分支或未闭合引用统一返回 `artifact-not-found` 且零宿主授权问询。投递回执与收件记录同批原子保存目标 turn 与真实原生产者定位。
- **最小跨对话读取例外**：在 `timeline-branches` 的 `read_artifact` 归属条款增加严格受限的显式例外——目标 conversation 已消费的同分支、同输入归属树显式交接 `p1.` 引用，可在目标已装配 `read_artifact` 时续读。续读沿用 A 波两道 `read` 门（先以本次读页参数与原产出 `sources` 核验操作，通过后再解开原 `prepared` 快照核验原产出工具资源），成功读页持久绑定真实原生产者定位，全程原业务工具与原 formatter 仅执行一次，冷恢复复用已提交投递。

### 最小范围与不做的内容

- **最小范围**：仅限同一 session、同一分支路径、同一输入归属树内的 `conversation_message(mode="send")` 显式交接单个已闭合 `p1.` 引用，以及接收方在消费后经已启用 `read_artifact` 按两道读门续读。支持同树多跳转发（仍还原至最初真实生产者）。
- **明确不做**：不开放任意跨对话、跨输入、跨分支或跨 session 的附件读取；不开放裸 64 位旧内容地址的跨对话交接；不支持单条 `send` 批量交接数组或主动推送完整附件字节；不为未装配 `read_artifact` 的目标对话自动注入读工具或放宽目标可执行工具集；不改变 `ask`/`observe` 的参数形状，也不引入共享工作区、全局附件表或跨会话通信。

## Impact

- **受影响共同规格与拟议 Schema 影响**：
  - `conversation-delegation`（当前 `0.1.0`）：扩展 `conversation_message(mode="send")` 可选参数 `artifactRef`、收件与消费记录的原生产者谱系语义及显式交接条款；拟在交付时递增次版本（如 `0.2.0`）。
  - `timeline-branches`（当前 `0.1.0`）：对 `read_artifact` 归属条款作最小显式例外修订，限定同分支同输入归属树已消费交接；拟与同期 `recall-compacted-history` 合并发布时统一递增次版本。
  - `tool-conversations`（当前 `0.2.0`）：新增跨对话交接附件续读与原生产者核验条款，与 A 波 `p1.` 续读合同衔接；拟与同期按需能力合并发布时统一递增次版本。
  - 上述 schema 升版仅作拟议影响，不在本提案阶段修改现行 `openspec/specs/`、根 README 版本映射或实施矩阵。
- **兼容性与升级路径**：
  - 公开 API 与工具协议：`conversation_message(mode="send")` 新增可选字段 `artifactRef`，对既有不携带该字段的调用完全后向兼容；参数仍禁止未声明字段，`mode="ask"` 携带 `artifactRef` 按 `invalid-arguments` 拒绝。
  - 持久数据：既有日志中不含原生产者谱系字段的 `inbox:` 与已消费内部 `message:` 记录继续按原 `sources[]` 语义读取、消费与恢复，无需重写历史数据卷；新提交记录缺失或携带矛盾/跨树生产者定位时按 `corrupt-session`（503）拒绝，不静默降级。
  - 验收门禁：须在 TypeScript、Rust、Python 三语言全部完成实现、失败/恢复/撤权对抗性验收及源码目录外实际分发产物消费验证后，方可归档并更新实施矩阵。[设计](design.md) · [三语言验收任务](tasks.md) · [委派增量](specs/conversation-delegation/spec.md) · [分支增量](specs/timeline-branches/spec.md) · [工具增量](specs/tool-conversations/spec.md)
