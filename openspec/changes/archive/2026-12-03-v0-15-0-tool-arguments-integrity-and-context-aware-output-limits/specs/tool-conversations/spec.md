## MODIFIED Requirements

### Requirement: 工具参数唯一持久事实

模型 `toolCalls` 及其原始 `arguments` SHALL 作为原请求的一份不可变事实保存；消息、执行调用、计数和终态更新 SHALL 引用原事实，不因参数重复造成合法响应的 `record-too-large`。恢复 SHALL 保留原 provider 调用身份、原 `callRef` 及工具配对。解析后的执行参数 SHALL 固定为独立快照，不因重启、实现变化或参数同值而重新 parse 或换来源。

持久化至 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 且参与后续模型历史回放的参数字符串 MUST 严格遵守以下完整性规则：
- **严禁按字符或字节硬切破坏 JSON 结构**：三语言 MUST NOT 对有效 JSON 参数执行原始前缀切片（彻底消除 4,096 字符硬切）；
- **保持 `call:<ref>.rawArguments` 既定 64 KiB 外置与 1 MiB 超限边界并统一按序列化字节判定**：三语言统一按外置载荷的 JSON 序列化 UTF-8 字节数判定 `> 65,536` B 外置至 `artifacts/<sha256>.json`（杜绝控制字符转义膨胀导致单批超限），`> 1 MiB` 标记 `argumentsOversized: true`；
- **模型自生成大参数（如 `edit`/`write`/`apply_patch`）完整保真**：在 `conv:<cid>:msg:<idx>.toolCalls[].arguments` 上，单调用经 JSON 内部序列化字节（`serializedInnerJsonBytes(s) = utf8Bytes(jsonStringifyUtf8(s)) - 2`）不超过 **`256 KiB`（`262,144` B）**且不超出单批次 `BatchAdmit` 消息参数预算（`min(384 KiB, max(0, 896 KiB - fixedCommitOverhead))`）时，MUST **100% 原样保留完整 `rawArguments`**（避免模型刚使用 `edit`/`write` 生成内容即在历史中被截断）；
- **超限或超批次预算时输出确定性合法 JSON 摘要对象**：仅当单调用超过 `256 KiB` 序列化字节、超过 `1 MiB`（`isOversized`）或极端并行批次超出 `BatchAdmit` 剩余行预算时（按 `(serializedInnerJsonBytes ASC, originalIndex ASC)` 优先保真较小调用），三语言 MUST 将溢出条目编码为确定性合法 JSON 对象（Tier-1 严格 `serializedInnerJsonBytes <= 8,192` B；当多调用 Tier-1 合计仍超剩余预算时自动降级为 Tier-2 极简合法 JSON 摘要 `{ (_argumentsTruncated | _argumentsOversized): true, _totalBytes, _artifactRef? }`）：
  1. 若原参数（`<= 2 MiB`）按严格有限 RFC 8259 JSON（拒绝 `NaN`/`Infinity`/`1e999`）可解析为 JSON 对象，按 Unicode 码点（UTF-8 字节）升序保留短顶层标量字段（`null`、`boolean`、有限数值或 `serializedInnerJsonBytes <= 512` 的字符串，排除保留摘要键，累计 `<= 4,096` B）以保留 `file_path`/`command`/`path` 等关键上下文，并附带 `_argumentsTruncated: true`（或超限时 `_argumentsOversized: true`）、`_totalBytes`、被省略字段名 `_omittedFields`（单键 `<= 128` 序列化字节、最多 64 项且总序列化字节 `<= 2,048` B，未列全时补 `_omittedFieldCount`）及外置时的 `_artifactRef`；
  2. 若解析为合法非对象 JSON，输出 `{ (_argumentsTruncated | _argumentsOversized): true, _totalBytes, _nonObject: true, _artifactRef? }`；
  3. 若原参数超过 `2 MiB` 解析保护上限，直接输出极简合法摘要 `{ (_argumentsTruncated | _argumentsOversized): true, _totalBytes, _artifactRef? }`；
  4. 若原参数（`<= 2 MiB`）本身为超限非法 JSON 或含非有限数值，输出 `{ _invalidJsonArguments: true, (_argumentsOversized: true)?, _totalBytes, _preview: serializedPrefix(<= 1024 B), _artifactRef? }`（清理孤立 UTF-16 代理对）。

#### Scenario: 模型调用 16 KiB 至 200 KiB 的 write/edit 工具在历史与重放中 100% 完整保真
- **WHEN** 模型依次发出 `16 KiB` 与 `200 KiB` 有效 JSON 参数的 `write`/`edit` 工具调用（后者的 `call:<ref>.rawArguments` 自动外置至 `artifacts/<sha256>.json`）
- **THEN** 两次调用的 `conv:<cid>:msg:<idx>.toolCalls[0].arguments` 均原样保留完整合法 JSON（零字符截断），下一轮经 `anthropic-messages`/`openai-responses`/`chat-completions` 回放均完整还原原始 `file_path` 与 `content`，且 `BatchAdmit` 远低于 `1 MiB`

#### Scenario: 超过 256 KiB 或极端并行大批次与超限参数生成合法自描述 JSON 摘要且零 record-too-large
- **WHEN** 模型发出单次 `350 KiB`（`<= 1 MiB`）带 `file_path` 与超大 `content` 的 `write` 调用、超过 `1 MiB` 的超大调用，或同轮并发 10 个各 `55 KiB` 的大参数工具调用
- **THEN** 全部批次顺利落盘且单行 `Journal` 严格低于 `1 MiB`；超大或被挤出的 `msg.toolCalls[].arguments` 均为严格 `<= 8 KiB` 的合法 JSON 摘要对象（保留 `file_path`、`_totalBytes`、`_omittedFields` 与 `_argumentsTruncated`/`_argumentsOversized`/`_artifactRef`），绝不产生非法半截 JSON 或误导性 `{}`

#### Scenario: 大参数与最大范围内的输入合批
- **WHEN** 48,000字节输入收到合法单工具响应，参数blob分别为200,000、490,000和520,000字节，完整默认观察流低于512KiB且无更早停止
- **THEN** 三语言均完成，原工具只执行一次、模型共两次，原事实及值分片正确，所有Journal批次仍不超过1MiB

#### Scenario: 转义和多工具调用
- **WHEN** 原协议限制内的响应包含需要JSON转义的参数或多个provider调用
- **THEN** 历史、工具执行、事实读取与冷恢复保留每个原调用及参数，不交叉配对或因重复编码超限

#### Scenario: 原结果已提交但工具批次未提交
- **WHEN** 模型工具结果已持久保存，后续工具批次部分写入便中断
- **THEN** 冷恢复采用原模型结果建立原工具批次，不重采样，不从孤立文件补成成功，不重复外部工具

#### Scenario: 已解析参数后关闭并恢复
- **WHEN** 执行参数快照已保存，派发前关闭，随后显式恢复
- **THEN** 使用原参数和原callRef，不重跑parseArguments，原工具池边界和原安全重放规则仍适用

#### Scenario: 参数文件写入失败
- **WHEN** 参数内容文件写入失败且Journal仍可用、没有更早停止
- **THEN** 记录真实storage-failed和未执行事实，不伪装参数校验错误、模型网络重试或工具已执行；Journal自身追加不明仍停止派发并等待明确恢复

#### Scenario: parse扩展后的参数超过存储上限
- **WHEN** 合法原始参数经parseArguments转换后，序列化执行参数超过既有maxArtifactBytes
- **THEN** 三语言均记录tool-arguments-too-large和未执行事实，不写入超限参数文件，也不派发工具

### Requirement: 有界正文与来源读取

`artifactRef` 截断机制 SHALL 作为防止单个或单批超大工具输出吞噬模型整个上下文窗口的**安全兜底**，其单次工具回执内联上限 `effectiveLimit` MUST 不再写死为 `8,192` 字节，而是按当前对话生效模型 `contextTokens` 的百分比经 IEEE-754 `f64` 确定性动态计算：
- **单调用动态上限（`resolveSingleToolOutputLimit`）**：取 `ratio = Profile.context.toolOutputContextRatio ?? 0.10`（默认 **10%**）、`ceiling = Profile.context.maxToolOutputBytes ?? 262_144`（默认 **`256 KiB`**）；当当前绑定模型的 `contextTokens > 0` 时，计算 `windowBytes = contextTokens * 4`、`floorBytes = max(1_024, min(8_192, ceiling, windowBytes))`、`min(ceiling, max(floorBytes, floor(contextTokens * ratio * 4.0)))`（例如 128K 模型约 `50 KiB`、200K 模型约 `78 KiB`、1M 模型封顶 `256 KiB`、8K 模型收敛至 `8 KiB`，且对任意 `contextTokens >= 1` 恒保证 `>= 1,024` B 封装下界）；当 `contextTokens` 不可用（如独立调用或极端缺省）时，回退至合理兜底默认值 `min(ceiling, 65_536)`（**`64 KiB`**）；
- **并行批次防爆窗与防 `413` 分配（`resolveToolOutputLimit`）**：当同一工具批次包含 `K > 1` 个调用时，计算 `batchFloor = max(1_024, min(16_384, ceiling * K, windowBytes))` 与 `batchCap = contextTokens > 0 ? min(393_216, max(batchFloor, floor(contextTokens * min(ratio * 2.0, 0.30) * 4.0))) : 393_216`（硬上限 `384 KiB`），单调用上限取 `min(singleLimit, max(1_024, floor(batchCap / K)))`；
- **按 JSON 内部序列化字节精准约束**：领域工具经 `toModel` / `toModelParts`（多文本段统一以 `"\n"` 拼接；当返回多模态 `parts` 并与 `content` 同存时，文本预算减半取 `max(1_024, floor(effectiveLimit / 2))` 以保证双份文本总序列化字节仍 `<= effectiveLimit`）渲染后的展示文本，仅当其 `serializedInnerJsonBytes` 超过对应文本预算时，三语言运行时 SHALL 统一经 `addressDisplay` 持久化原始未二次 JSON 编码的展示 UTF-8 字节并绑定标准生产者作用域续读句柄 `call.continuation = { p1, kind: "evidence" | "projection", digest, bytes }`（`p1 = "p1." + sha256("p1\0" + sessionId + "\0" + callRef + "\0" + kind)`），经统一二分编码向模型注入在 UTF-8 码点边界截断的有界预览（总回执 `serializedInnerJsonBytes <= textLimit`，保留 `toModelParts` 全部 `image` 块）及精确 `offset = previewUtf8Bytes` 与 `"limit": effectiveLimit` 的内置 `read_artifact` 续读指引；工具错误回执独立保持 `<= 8,192` 序列化字节上限；
- **消除冗余调度缓存与长历史存储防超限**：新提交的 `call:<ref>` MUST 不再将 `receiptContent`/`receiptParts` 冗余复制至 `call.schedule.content`/`call.schedule.parts`（调度读路径向后兼容回退 `call.schedule.content ?? call.receiptContent`），旧记录 `schedule.content` 校验上限同步放宽至 `256 KiB` 序列化字节；`PairReceipts` 若含大体积在途 ACK 更新、延迟调度合批（含 `call_updates` 整行 `<= 768 KiB` 并强制单条保底推进）及 `recall_context` 原文召回（超过 `effectiveLimit` 时同样转存 `p1.` 续读预览并经 `storeEvidence` 存证）均 MUST 严格确保单行 `Journal` 低于 `1 MiB`；TypeScript 单行 `request:<ref>` 超过 `64 KiB` 时 MUST 将 `{ messages, tools?, scheduling?, schedulingHistory? }` 透明外置至 `requestBody: { artifactRef, bytes }`（零影响 `artifactSource` 与浅读取）；
- `read_artifact` 同源挂载于满足 `hasActiveDomainTools || hasDeferredPool || hasSearchTools || canComm || hasLoadSkill || hasCompactedHistory || hasInboxArtifacts || hasOwnPersistedArtifacts` 的全部对话。

#### Scenario: 超大工具输出自动转存产物并通过 read_artifact 分页读取
- **WHEN** 对话绑定 `contextTokens = 200_000` 的模型（默认 `10%` 占比即 `effectiveLimit = 80,000` B），业务工具（含自定义 `toModel` 与 `toModelParts`）先后返回 `20 KiB` 源码与 `200 KiB` 日志
- **THEN** `20 KiB` 源码在 `role: 'tool'` 中一次完整内联返回、零 `p1.` 截断；`200 KiB` 日志自动落盘 `p1.<sha256>` 并返回 `serializedInnerJsonBytes <= 80,000` B 的预览、精确 `offset = previewUtf8Bytes` 与 `"limit": 80000` 续读提示，模型调用 `read_artifact({ artifactRef, offset, limit })` 可按 UTF-8 码点边界无缝续读剩余全部字节且与原渲染文本逐字节一致

#### Scenario: 并行多路大输出、延迟调度与重转义载荷均严守 1 MiB 日志安全边界
- **WHEN** 模型在 200K–1M 上下文下同轮并行发起 8 次均返回 `100 KiB`（含大量 `\u0000` 与引号）的工具调用，并在开启 `toolScheduling` 下多轮累积大工具回执与延迟完成结果
- **THEN** 单批 `PairReceipts`、单条 `call:<ref>`、延迟调度回执、`recall_context` 与冻结 `request:<ref>` 全部成功落盘零 `413 record-too-large`、零 `503 corrupt-session`

### Requirement: 附件成功页完整编码并按字节推进
三语言内置系统 `read_artifact` SHALL 统一接收 `{ artifactRef, offset?, limit? }`（`artifactRef` 为必填 `p1.<sha256>` 或 `<sha256>`，`offset` 缺省 `0` 且须为 `>= 0` 安全整数［`offset > totalBytes` 报 `400 invalid-arguments`］，`limit` 缺省为当前对话的动态 `effectiveLimit`［独立/无模型上下文回退 `65,536` B］且须为 `>= 1` 安全整数，传入 `limit > effectiveLimit` 时**安全限幅至 `effectiveLimit`** 而非报错打回）。成功工具消息的 `content` SHALL 是完整可解析 JSON 对象 `{ artifactRef, text, nextOffset, totalBytes, done }`。选片由三语言一致的二分编码器 `encodeArtifactPage` 计算，同时满足 `effectiveLimit` 与**完整序列化 JSON 工具回执的 `serializedInnerJsonBytes(encoded) <= effectiveLimit` 硬上限**（精确计入 `artifactRef`、字段名、坐标数字宽度、定界符与全部 `"`/`\`/`\n`/`\u00xx` 转义膨胀）。该系统页属于**终态分页原语**，MUST 严格绕过通用回执截断管线，**绝不二次截断、绝不生成新二次产物文件、绝不挂接 `continuation` 或发布嵌套续读提示**，其证据以 `{ value: page }` 直接内联保存。

起点落于多字节 UTF-8 字符内部时向前对齐到下一完整码点起点；当起点未到末尾（`start < totalBytes`）且 `limit`（如 `1..3`）小于起点单个多字节字符字节宽度时，自动将本次切片上限推进至该完整单字符末尾（仍受 `effectiveLimit` JSON 上限约束），保证任意合法非 EOF 请求均严格推进至少 1 个完整 UTF-8 码点；`start === totalBytes` 时返回 `text: ""`、`nextOffset: totalBytes`、`done: true`。`p1.` 查找 MUST 按 `call.continuation.p1` 持久字面值匹配，严禁按当前 `sessionId` 重算（保障 `forkSession` 换新 `sessionId` 后无缝续读）。

#### Scenario: 满页含需要转义的文本
- **WHEN** 模型在绑定 `contextTokens = 200_000`（`effectiveLimit = 80,000` B）的会话中省略 `limit` 或请求超额 `limit = 500_000` 读取含连续引号、反斜线、换行、控制字符（`\u0000`）及跨页中文的 `200 KiB` 产物
- **THEN** 超额 `limit` 自动限幅至 `80,000` B，每次返回的完整 JSON 回执严格满足 `serializedInnerJsonBytes <= 80,000` 字节且绝不被二次截断或生成新产物；逐页沿 `nextOffset` 可读至 `done=true`，各页 `text` 拼接后与原字节逐字节一致，原业务工具只执行一次

#### Scenario: 最后一页及恰在末尾
- **WHEN** 剩余字节均可放入本页，或请求从 `offset === totalBytes` 开始
- **THEN** 返回 `done=true`、`nextOffset === totalBytes`、`totalBytes` 准确；从末尾开始时 `text` 为空

#### Scenario: 请求范围非法或不可能前进
- **WHEN** `offset > totalBytes`、`offset < 0` 或 `limit < 1`；另在 3 字节中文字符起点处传入 `limit = 1`
- **THEN** 前者返回有界 `400 invalid-arguments`；后者安全推进该单个完整中文字符（3 字节）且 `nextOffset === start + 3`，永不零推进死循环

### Requirement: 技能披露来源随实际消费传播
运行时 SHALL 严格区分 **Prefix 固定技能**（`activeBinding.loadedSkills` → Layer 3 系统提示词）与**运行中按需 `load_skill({ id })`**，确保动态加载技能 **0% 破坏既有历史 Prefix KV Cache**：
- 调用 `load_skill({ id })` SHALL NOT 修改 `activeBinding.loadedSkills`，SHALL NOT 变更 Layer 3 系统提示词，MUST 将技能正文（规范 JSON：`{ id, name, description, content, compatibility?, resources? }`，严禁包含宿主磁盘路径）直接作为当前工具调用的 `role: 'tool'` 尾部回执写入对话历史；
- `load_skill` 内联阈值 SHALL 取 **`skillInlineLimit = min(max(32_768, effectiveLimit), max(1_024, floor(393_216 / batchSize)))`**（单调用不低于 `SKILL_INLINE_RECEIPT_BYTES = 32 KiB`，并在大上下文模型上随 `effectiveLimit` 自动放宽）：序列化 JSON 回执的 `serializedInnerJsonBytes <= skillInlineLimit` 时一次完整内联返回（其 `call.evidence` 经 `storeEvidence` 持久化为合法 JSON 且不写入调度器 `schedule.content`）；超过 `skillInlineLimit` 时将**原始未二次 JSON 编码的技能 `body` UTF-8 字节**经 `addressDisplay` 持久化并挂接标准 `call.continuation`（`p1.<sha256>`），在严格满足 `serializedInnerJsonBytes <= effectiveLimit` 的预览 JSON 回执（最小预览预算 `min(512, floor(effectiveLimit / 4))`，三语言均支持按需收缩 `resources`/`description`/`name`）中返回 `{ id, name, description, compatibility?, resources?, truncated: true, artifactRef: p1, totalBytes, nextOffset: previewUtf8Bytes, preview, hint }`（`call.evidence` 仅存该合法 JSON 预览对象），模型按 `offset: nextOffset` 调用 `read_artifact` 即可逐字节无缝拼接出完整技能正文，不再硬报错 `skill-too-large`；
- 技能加载回执不向对话消息传染业务 `sources` 撤权标签，且可跨冷重启与历史查询确定性读取。

#### Scenario: 加载技能后正常参与后续采样与历史读取
- **WHEN** 模型调用 `load_skill({ id })` 加载允许范围内的技能说明
- **THEN** 技能正文持久记录在对应 `role: 'tool'` 回执中且 `activeBinding.loadedSkills` 不变，后续历史查询与上下文组装均可确定性读取

#### Scenario: 深度对话中途调用 load_skill 保持 System Prompt 逐字节恒定并支持 20 KiB 一次内联与 48 KiB 产物分页
- **WHEN** 已进行多轮推理且开启 `toolScheduling` 的对话分别在 32K 模型（`effectiveLimit = 13,107` B、`skillInlineLimit = 32 KiB`）调用 20 KiB 与 48 KiB 技能，并在 200K 模型（`effectiveLimit = 80,000` B、`skillInlineLimit = 80,000` B）调用 48 KiB 与 120 KiB 技能
- **THEN** 每次调用后下一次出站请求的 `system[0]` 与 `activeBinding.loadedSkills` 与调用前逐字节完全一致（Prefix KV Cache 0% 失效）；32K 模型下 20 KiB 完整内联、48 KiB 自动落盘 `p1.<sha256>` 返回 `<= 13,107` B 预览；200K 模型下 48 KiB 完整内联、120 KiB 自动落盘 `p1.<sha256>` 返回 `<= 80,000` B 预览，通过 `read_artifact` 从 `nextOffset` 续读拼接后均与原技能正文逐字节一致且零 `corrupt-session`

### Requirement: 跨对话交接附件沿原生产者续读
当接收方 `Conversation` 消费了同会话对话树交接过来的 `p1.` `artifactRef` 并调用 `read_artifact({ artifactRef, offset, limit })` 时，运行时 SHALL 通过交接记录定位最初真实原生产者 `callRef`，直接按接收方当前模型的动态 `effectiveLimit` 安全 JSON 页与 UTF-8 码点边界读取不可变产物字节（原业务工具绝不重复执行），不再附加宿主业务 `sources` 读门复核；若持久交接记录与底层原产物校验不一致则按 `corrupt-session` 拒绝。

#### Scenario: 原生产子对话已关闭后父对话仍能按交接引用完整分页读完产物
- **WHEN** `ephemeral` 子对话产出超过其动态输出上限的 `p1.<sha256>` 产物引用交接给父对话后进入 `'closed'`，父对话调用 `read_artifact`
- **THEN** 父对话按原不可变产物字节稳定读完全部内容且子对话原工具零重跑
