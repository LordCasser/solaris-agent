# 设计：同一输入归属树内附件显式交接（E0 + E1）

本设计供 TypeScript、Rust、Python 三套原生 SDK 实施与评审。参数与投递合同以[委派增量](specs/conversation-delegation/spec.md)为准，跨对话读取边界见[时间线增量](specs/timeline-branches/spec.md)，续读页与原生产者核验见[工具增量](specs/tool-conversations/spec.md)。三语言各自保持本语言的数据结构、异步模型与内部记录编码，不要求统一源码目录树或私有字段拼写。

## 1. 职责切分与所有权

| 所有者 | 读入 | 产出与持久化边界 |
|---|---|---|
| 委派消息层（`send` 与 `inbox` 消费） | 发送方当前闭合历史、已消费交接、请求参数 `{mode:"send", conversationId, content, artifactRef?}` 与目标 turn 状态 | E0：冻结发送方材料涉及的 `sources[]` 与原生产者 `callRef` 谱系定位；E1：校验同树已闭合 `p1.` 归属并同批原子提交 `send` 回执与绑定目标 turn 的收件记录；消费时同批标记已消费并写入带谱系与显式交接绑定的内部消息 |
| 历史与分支归属解析层 | 固定分支路径、提交上界 `untilCommit`、目标 conversation 的历史与已提交 `call:` 记录 | 对 `read_artifact` 解析可寻址范围：目标 conversation 自身已提交调用（含同批先行项），加上同一分支路径、同一输入归属树内该 conversation **已消费**显式交接的 `p1.` 引用及其真实原生产者定位 |
| 附件续读与授权门（A 波 `read_artifact`） | 读页参数 `{artifactRef, offset, limit}` 与解析出的真实原生产者 `call:` 记录 | 严格执行两道 `read` 门：先用读页参数与原产出冻结 `sources` 校验 `read_artifact` 操作，通过后才解开原 `prepared` 快照校验原产出工具具体资源；成功读页持久化真实原生产者定位（含跨对话定位）与冻结 `sources` |
| 后续再交付与压缩/召回边界 | 冻结模型请求、W-05 摘要、B 波 `recall`、公开历史、宿主事实读及再次 `ask`/`send` | 按已持久化的真实原生产者定位递归复核具体 `prepared` 资源与冻结 `sources`；任一必需资源撤权或不可确认即拒绝或阻塞，零交付 |

## 2. E0：补齐 `send` 与消费记录的原生产者谱系

### 2.1 现有缺口与最小扩展

当前 `conversation-delegation@0.1.0` 中，`send` 投递与消费仅记录粗粒度 `sources[]`，在以下两条路径留下盲区：

1. 发送方接触过某条带 `prepared` 参数的普通工具回执（或其 `read_artifact` 读页、或 B 波 `recall` 候选、或先前收到的 `send`/`ask` 转述），随后向同树另一对话发送内部消息；若宿主仅撤销该具体 `prepared` 资源的读取权而保留其粗粒度 `sources` 标签，消费方及后续摘要/出站无法按单资源 `prepared` 粒度拦截。
2. 缺乏受信原生产者 `callRef` 定位，使消费方无法验证跨对话交接的 `p1.` 引用确实源自同一分支、同一输入归属树的某条已闭合调用。

E0 在 `inbox:` 投递记录与已消费内部 `message:` 记录上新增可选的**原生产者谱系定位集合**（每条记录至少可唯一还原原产出调用的 `callRef`、原 `conversationKey`/`conversationId` 及该调用的冻结 `sources`；由调用记录自身继续持有原工具名、`prepared` 快照与表示元数据，不重复复制工具大参数或完整附件正文）。

### 2.2 谱系闭包构造与向后兼容

- **构造范围**：与既有 `sentSources` 保持完全一致的边界——仅覆盖发送方自身已提交历史中的工具回执（含普通业务调用、`read_artifact` 读页追溯至其真实原生产者、`recall` 回执展开其实际消费候选、已成功 `ask` 回答展开其目标快照闭包）以及发送方已消费内部消息传递的谱系；绝不聚合无关父/兄弟历史。
- **向后兼容**：历史日志中不存在该谱系字段的既有 `inbox:` 与已消费内部 `message:` 记录，读取、消费、压缩、冷开和恢复均继续按原 `sources[]` 语义处理，不重写旧日志，也不误报 `corrupt-session`。
- **新记录严格性**：新提交的带谱系记录若指向缺失、未提交、非同树或类型矛盾的原调用记录，必须按 `corrupt-session`（503）拒绝交付，不得降级为仅检查 `sources[]` 或空来源。

## 3. E1：同树 `send` 显式附件交接与父轮续读

### 3.1 工具参数与单条限制

`conversation_message` 在 `mode="send"` 下扩展为 `{mode: "send", conversationId, content, artifactRef?}`：

- `artifactRef` 为可选字符串，首版每条 `send` 至多交接一个引用；不接受数组、空串、空白或非字符串。
- 格式必须精确匹配 A 波新版续读标识 `^p1\.[0-9a-f]{64}$`。拒绝裸 64 位旧内容地址（避免多生产者歧义与旧路径语义漂移）。
- `mode="ask"` 携带 `artifactRef` 按 `invalid-arguments` 拒绝；未声明字段继续拒绝。

### 3.2 归属校验、零泄露顺序与原子投递

发送方调用 `conversation_message(mode="send", ..., artifactRef)` 时，在单一串行校验与投递路径上按固定顺序裁决：

1. **参数与身份前置校验**：校验参数形状、目标 `conversationId` 属于同一 session、同一分支路径、同一输入归属树且未终结（非法归属仍沿 `conversation-forbidden`，已终结沿 `target-finished`）。
2. **引用可达性与闭合性校验（零宿主问询）**：
   - 在当前固定分支路径上，仅检查发送方自身**已可达**的 `p1.` 集合：① 发送方自身已提交的已闭合（`succeeded`）产出调用（含同批串行先行完成项）发布的 `p1.`；② 发送方已消费的同树显式交接所获得的 `p1.`（支持同树多跳转发，但必须直指最初的真实原生产者 `producerCallRef`）。
   - 若该 `artifactRef` 属于其他 session、其他输入归属树、兄弟/冻结分支、当前分支不可达路径、发送方未收到的其他对话调用，或原调用尚未闭合/已失败/已取消，**在任何宿主授权问询与字节读取之前**统一返回 `artifact-not-found`，不泄露该引用是否存在于日志或磁盘中。
   - 若同路径内同一 `p1.` 出现重复或矛盾的原生产者绑定，返回 `corrupt-session`。
3. **接收方当前读权复核**：
   - 校验接收方对本次 `send` 冻结 `sources` 及全部谱系原生产者（含本次交接 `artifactRef` 的真实原生产者 `sources` 与原工具 `prepared` 资源）的当前 `read` 权限。
   - 明确拒绝返回 `conversation-forbidden`（`details.constraint="material-read"`）；不可确认按 `authorization-unavailable`/blocked 处理。
   - 绝不要求原产出工具属于接收方的可执行工具集合（遵循既有执行权与读取权分离合同）。
4. **单批原子持久提交**：
   - 异步授权完成后，在同一 session 串行提交边界再次核对发送方执行资格、停止决定、原期限、目标仍处于可接纳状态（非终态），以及原生产者仍在当前路径有效。
   - 在**同一次持久提交批次**中写入：① 发送方 `conversation_message` 的 `accepted` 配对回执（以发送方 `callRef` 为稳定消息身份，回执中标明已交接的 `artifactRef`）；② 绑定目标 `targetTurn` 的 `inbox:` 收件记录，内含 `sources[]`、E0 谱系定位集合与本次显式交接的受信绑定（`artifactRef`、真实原生产者 `producerCallRef`、`producerConversationId`、`producerConversationKey`、表示种类与长度/校验关联）。
   - 该批次不读取附件正文，不复制附件字节，不重跑原业务工具或原 formatter。

### 3.3 目标消费与 `read_artifact` 续读

1. **安全边界消费**：
   - 目标 conversation（典型为父轮）在模型/工具批次闭合后的既有安全边界消费待收 `inbox:` 消息。
   - 消费前复核目标对每条待收消息冻结 `sources` 及全部谱系原生产者（含交接 `artifactRef` 的真实原生产者 `prepared` 资源）的当前 `read` 权限：
     - 明确拒绝：不消费、不写入消息正文、不赋予 `read_artifact` 寻址权，按既有目标轮撤权/收尾规则终止（零交付）；
     - 不可确认：保持 `pending` 与检查点 `blocked`，等待显式恢复；
     - 通过：在同一提交批次中标记 `inbox:` 为 `consumed`，追加带发送方标识、来源说明、E0 谱系与显式交接元数据的内部消息 entry。内部消息文本提示模型已收到交接的 `artifactRef`，若目标已装配 `read_artifact` 则可直接从偏移 0（或自选偏移）按 `{artifactRef, offset, limit}` 续读。
   - 未消费（`pending`）或因目标终结/取消而被标记 `discarded` 的交接记录**绝不**向目标开放 `read_artifact` 寻址权。
2. **目标续读与 A 波两道读门**：
   - 目标对话调用 `read_artifact({artifactRef, offset, limit})` 时，解析器先查目标自身已提交调用，未命中时再查目标在当前固定分支路径上**已消费**的同树显式交接记录。
   - 未启用 `read_artifact` 的目标对话不会因收到交接而被自动注入读工具，若模型伪造调用仍按未启用工具拒绝。
   - 命中已消费交接后，解析器通过受信 `producerCallRef` 定位同分支同输入归属树内的真实原生产者 `call:` 记录，核验其仍处于 `succeeded` 且其 `p1.` 与交接绑定一致（不一致则 `corrupt-session`），随后**严格沿用 A 波两道读门**：
     - 第一道 `read`：以本次 `read_artifact` 的原始参数 `{artifactRef, offset, limit}` 与原产出冻结 `sources` 检查操作读取权；未通过前不解开原 `prepared` 附件、不读目标字节。
     - 第二道 `read`：仅第一道通过后，按需解开原生产者的 `prepared` 快照，以原产出工具名 + 原 `prepared` 参数 + 同一冻结 `sources` 检查具体资源读取权；拒绝或不可确认时零正文字节读取、零切片交付。
   - 成功读页记录保存完整 JSON 页并持久化**真实原生产者 `producerCallRef`（及其原对话归属）与冻结 `sources`**。页记录本身遵循 A 波 8192 字节完整 JSON 信封、UTF-8 码点对齐与严格推进规则，绝不产生“页的页”。
3. **后续消费、压缩、召回与撤权零交付**：
   - 目标（父轮）随后发送给 provider 的冻结请求、公开历史读取、宿主事实查询、W-05 阻塞压缩、F 波手动压缩、B 波 `recall` 检索/合成、以及父轮继续发起的 `ask`/`send`，在构造材料闭包时都会展开：
     - 已消费内部消息的 E0 谱系原生产者；
     - 已提交交接读页所指向的真实原生产者。
   - 一旦原 `prepared` 资源被撤权（即使粗粒度 `sources` 标签仍允许），消费、续读下一页、进入摘要、经 `recall` 召回、读取历史或提交最终助手回复均拒绝或阻塞，**零交付失权正文**。

### 3.4 多跳交接与分叉边界

- **同树多跳**：若 A 产出 `p1.X` → `send` 交给同树 B → B 消费后再 `send(artifactRef="p1.X")` 交给同树 C，B 的校验通过其已消费交接确认 `p1.X` 可达，投递给 C 的交接记录仍绑定最初的真实原生产者 A 的 `callRef`（而非 B 的 `send` 或 `read_artifact` 调用）。C 续读时直接对 A 的原工具与原 `prepared` 做两道门授权。
- **分叉与 `rewind`**：
  - `rewind` 到已包含目标消费提交的安全点 `P` 后，新分支继承该安全点前缀内的原生产者与已消费交接，仍满足同分支路径约束；
  - 截点 `P` 之后才发生的交接、或另一兄弟分支上的交接，在新分支上均不可寻址（`artifact-not-found`，零问询）。
- **子对话终结后的可读性**：只要原产出调用与 `send` 投递在子对话终结前已完整提交，且目标（如父轮）在同一分支、同一输入归属树内已完成消费，子对话随后正常完成或被局部取消均不破坏已提交的不可变展示字节与受信归属；父轮在当前权限成立时仍可继续读完，全程原业务工具与 formatter 仍只执行一次。

## 4. 失败、并发与冷恢复边界

| 持久边界 | 显式恢复与可观察结果 |
|---|---|
| `send(artifactRef)` 校验失败（跨树/跨分支/未闭合/非 `p1.`）或接收方读权拒绝 | 零 `inbox:` 写入；归属不可达直接配对 `artifact-not-found`（零宿主问询）；参数非法配对 `invalid-arguments`；读权拒绝配对 `conversation-forbidden` |
| `send(artifactRef)` 批次未完整落盘即崩溃 | 尾部修复丢弃半批次；显式恢复按发送方原未配对 `ToolCall` 重试或保守收尾，不出现“已收件无回执”或“有回执无收件”的分裂状态 |
| `send(artifactRef)` 完整提交后进程关闭或重启 | 冷开零派发；显式恢复直接复用已提交的 `inbox:` 投递与 `accepted` 回执，绝不重复投递、不重执行原业务工具或 formatter |
| 目标轮消费提交前撤权或关闭 | 关闭保留 `pending` 收件，冷开零消费；恢复后消费前重新授权，撤权则零消费与零交付 |
| 目标轮已消费交接并读过第 1 页后冷关重开 | 打开与查询零派发；恢复后父轮凭同一 `p1.` 引用和 `nextOffset` 从原不可变字节继续读页，原业务调用与 formatter 计数恒为 1 |
| 交接指向的底层展示字节缺失/摘要不符，或受信谱系矛盾 | 两道读门通过后发现字节缺失/损坏返回 `artifact-unavailable`（503）；受信 `producerCallRef` 缺失、跨树或与 `p1.` 矛盾返回 `corrupt-session`（503），均零正文交付 |

## 5. 语言实现映射与拟议 Schema 影响

三套原生实现各自在以下对应模块落地本设计，不改变公开包单一入口原则：

- **TypeScript**（[原生规范](../../../typescript/openspec/specs/native-runtime/spec.md)）：`core/conversation/delegation/message.ts`、`state.ts`、`tools.ts`、`receipts.ts`、`session/factRead.ts`、`session/requestMaterial.ts` 与 `core/tool/batch.ts`。
- **Python**（[原生规范](../../../python/openspec/specs/native-runtime/spec.md)）：`core/conversation/delegation/message.py`、`state.py`、`tools.py`、`receipts.py`、`core/tool/read_artifact.py`、`session/fact_read.py` 与 `session/request_material.py`（实施 E0 时一并补齐 `_call_material` 在 `frozen` 存在时对 `producerCallRef` 的严格校验）。
- **Rust**（[原生规范](../../../rust/openspec/specs/native-runtime/spec.md)）：`core/conversation/delegation/message.rs`、`state.rs`、`tools.rs`、`receipts.rs`、`core/tool/read_artifact.rs`、`session/fact_read.rs` 与 `session/request_material.rs`。

拟议共同 Schema 影响：`conversation-delegation@0.1.0`、`timeline-branches@0.1.0`、`tool-conversations@0.2.0` 均在三语言全部完成验收并合入发布时统一评估并递增次版本，本提案阶段不修改现行版本映射。[治理合同](../../specs/multilanguage-sdk/spec.md#requirement-共同数据契约显式版本化) · [任务清单](tasks.md)

## 实现裁定（gemini-4-carbon 与 gpt-6.2-astra 独立判定一致）

1. **E0 谱系**：`inbox:` 与已消费内部消息新增有序去重数组 `producers?: [{callRef, conversationKey, conversationId, sources}]`（新记录恒写、无接触写 `[]`；按 callRef 去重防记录膨胀）；`producers` 记录**最初生产者**的对话身份，多跳中转不得覆写为中转方，损坏判据不得校验 `conversationId === senderConversationId`。发送侧 `inbox:<callRef>`、`call:<callRef>(succeeded)`、`accepted` 回执单批落盘；消费侧 `inbox:<id>(consumed)` 与带同构字段的内部消息单批落盘。两字段均缺=旧记录纯 `sources[]` 语义；任一存在时的矛盾（handoff 脱离 producers、未配对、continuation/sources 与原 call 矛盾、跨输入树）判 `corrupt-session`。
2. **E1 发送时校验**：`artifactRef` 限 `mode=send` 可选单值 `p1.<64hex>`（ask 携带/数组/裸摘要 → `invalid-arguments`）；校验与可达性解析（发送方路径已成功 continuation + 同批先行 draft 成功项 + 发送方已消费同树 handoff，多跳直接继承最初生产者）必须**前移到 coordination 的宿主 execute 问询与 sentSources（含 recall 候选回调）之前**，不可达配对 `artifact-not-found` 零问询零附件 IO 零收件写入；成功回执回显 `artifactRef`。
3. **跨对话读取例外（混合机制）**：发送期在发送方可达集解析最初原生产者并随收件持久传递（`handoff:{artifactRef,producerCallRef,conversationKey,conversationId,kind,bytes,digest}`，producerCallRef 必含于 producers）；接收方仅从**本对话分支过滤后历史的已消费消息**构建 handoff 所有权映射，并与当前分支快照的 `inbox.consumed` 及原 `call:` 交叉校验——不得扫内存 delegation inbox 或物理全分支记录（rewind 后串读反例）。`resolveArtifactOwner`：裸哈希本对话 ownedRefs；`p1.` 先本地 continuationOwners 再 handoffOwners，冲突 `corrupt-session`；两道门沿用，成功页 `producerCallRef` 写最初生产者；history/factRead 递归须按读页之前的已消费同树 handoff 校验跨对话定位，且返回项 conversationId 用原生产者而非读者。同分支、同输入树、consumed-only；父 pending/失败/消费前分叉一律 not-found 零问询。
4. **恢复**：幂等键=发送 callRef/inbox id；单批单行原子（半行截断即回滚）；落盘后崩溃仅回执未送达→恢复复用原回执；pending 收件零派发不可读，`recover` 在消费边界重检 E0+E1 当前 read（目标轮不存活标 discarded）；读页冷开零派发续读（原工具与 formatter 恒 1 次）；优先级 stop/closing/deadline > read 拒绝/未知（blocked）> 迟到结果；目标先终结 `target-finished` 零收件；两门通过后文件缺坏 `artifact-unavailable`。续读资格只要求原 `call.status==='succeeded'`，不要求原生产者对话仍健康（子 failed/result-unknown 后父仍可续读）。
