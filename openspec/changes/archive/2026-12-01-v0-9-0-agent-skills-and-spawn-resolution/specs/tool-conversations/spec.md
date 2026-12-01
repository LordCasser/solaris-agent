## MODIFIED Requirements

### Requirement: 有界正文与来源读取
领域工具返回经 `toModel` / `toModelParts`（多文本段统一以 `"\n"` 拼接）渲染后的展示文本超过内联阈值 `MODEL_OUTPUT_BYTES`（`8192` UTF-8 字节）时，三语言运行时 SHALL 统一经 `addressDisplay` 持久化原始未二次 JSON 编码的展示 UTF-8 字节并绑定标准生产者作用域续读句柄 `call.continuation = { p1, kind: "evidence" | "projection", digest, bytes }`（`p1 = "p1." + sha256("p1\0" + sessionId + "\0" + callRef + "\0" + kind)`），向模型注入在 UTF-8 码点边界截断的有界预览（总回执 `<= 8192` 字节，保留 `toModelParts` 全部 `image` 块）及精确 `offset = previewUtf8Bytes` 的内置 `read_artifact` 续读指引；`read_artifact` 同源挂载于满足 `hasActiveDomainTools || hasDeferredPool || hasSearchTools || canComm || hasLoadSkill || hasCompactedHistory || hasInboxArtifacts || hasOwnPersistedArtifacts` 的全部对话。

#### Scenario: 超大工具输出自动转存产物并通过 read_artifact 分页读取
- **WHEN** 业务工具（含自定义 `toModel` 与 `toModelParts`）返回 64 KiB 文本
- **THEN** `role: 'tool'` 回执严格控制在 8 KiB UTF-8 字节内并附 `p1.<sha256>` 与精确 `offset = previewUtf8Bytes`，模型调用 `read_artifact({ artifactRef, offset, limit })` 可按 UTF-8 码点边界无缝续读剩余全部字节且与原渲染文本逐字节一致

### Requirement: 附件成功页完整编码并按字节推进
三语言内置系统 `read_artifact` SHALL 统一接收 `{ artifactRef, offset?, limit? }`（移除历史 `callRef` 参数；`artifactRef` 为必填 `p1.<sha256>` 或 `<sha256>`，`offset` 缺省 `0` 且须为 `>= 0` 安全整数［`offset > totalBytes` 报 `400 invalid-arguments`］，`limit` 缺省 `8192` 且须为 `>= 1` 安全整数，传入 `limit > 8192` 时**安全限幅至 `8192`** 而非报错打回）。成功工具消息的 `content` SHALL 是完整可解析 JSON 对象 `{ artifactRef, text, nextOffset, totalBytes, done }`。选片由三语言一致的二分编码器 `encodeArtifactPage` 计算，同时满足 `effectiveLimit` 与**完整序列化 JSON 工具回执的 `8192` UTF-8 字节硬上限**（精确计入 `artifactRef`、字段名、坐标数字宽度、定界符与全部 `"`/`\`/`\n`/`\u00xx` 转义膨胀）。该系统页属于**终态分页原语**，MUST 严格绕过通用回执截断管线，**绝不二次截断、绝不生成新二次产物文件、绝不挂接 `continuation` 或发布嵌套续读提示**，其证据以 `{ value: page }` 直接内联保存。

起点落于多字节 UTF-8 字符内部时向前对齐到下一完整码点起点；当起点未到末尾（`start < totalBytes`）且 `limit`（如 `1..3`）小于起点单个多字节字符字节宽度时，自动将本次切片上限推进至该完整单字符末尾（仍受 `8192` JSON 上限约束），保证任意合法非 EOF 请求均严格推进至少 1 个完整 UTF-8 码点；`start === totalBytes` 时返回 `text: ""`、`nextOffset: totalBytes`、`done: true`。`p1.` 查找 MUST 按 `call.continuation.p1` 持久字面值匹配，严禁按当前 `sessionId` 重算（保障 `forkSession` 换新 `sessionId` 后无缝续读）。

#### Scenario: 满页含需要转义的文本
- **WHEN** 模型请求 `limit=8192`（或超额 `limit=32768`），材料含连续引号、反斜线、换行、控制字符（`\u0000`）及跨页中文
- **THEN** 超额 `limit` 自动限幅至 `8192`，每次返回的完整 JSON 回执严格 `<= 8192` UTF-8 字节且绝不被二次截断或生成新产物；逐页沿 `nextOffset` 可读至 `done=true`，各页 `text` 拼接后与原字节逐字节一致，原业务工具只执行一次

#### Scenario: 最后一页及恰在末尾
- **WHEN** 剩余字节均可放入本页，或请求从 `offset === totalBytes` 开始
- **THEN** 返回 `done=true`、`nextOffset === totalBytes`、`totalBytes` 准确；从末尾开始时 `text` 为空

#### Scenario: 请求范围非法或不可能前进
- **WHEN** `offset > totalBytes`、`offset < 0` 或 `limit < 1`；另在 3 字节中文字符起点处传入 `limit = 1`
- **THEN** 前者返回有界 `400 invalid-arguments`；后者安全推进该单个完整中文字符（3 字节）且 `nextOffset === start + 3`，永不零推进死循环

### Requirement: 按冻结请求预算披露技能目录并精确加载
对配置了允许技能集的 `Conversation` 主推理请求，SDK SHALL 基于当前轮次锁定的冻结 `skills.json` v2 清单（`pinnedSkillSnapshot`）与 `activeBinding.loadedSkills`（排除已固定在 Layer 3 的技能后形成 `onDemandEntries`，按 `id` 码点序排列）执行确定性非静默两阶段渐进披露（默认 `catalogBudgetTokens = 2048`，支持 `null` 不限）：
- 当 `onDemandEntries` 为空时，不注入 `<available_skills>` 且不挂载 `load_skill` 与 `search_skills`；
- 当 `disclosure === 'inline'`，或 `disclosure === 'auto'` 且内联目录估算 Token 未超过 `catalogBudgetTokens`（或为 `null`）时，在 Layer 3 注入完整 `<available_skills>` 目录并挂载 `load_skill({ id })`（不挂载 `search_skills`）；
- 当 `disclosure === 'search_only'`，或 `disclosure === 'auto'` 且超出 `catalogBudgetTokens` 时，SHALL NOT 静默截断条目，MUST 在 Layer 3 注入含 `total="N"` 与顶层 `/` 命名空间分组计数的明确 `<available_skills mode="search" total="N">` 摘要，并从首轮起同时恒定挂载 `search_skills({ query, prefix?, limit? })`（搜索范围为 `onDemandEntries`，`query` 必填非空去空白［允许 `"*"`］、`prefix` 禁非法路径、`limit` 默认 `16` 超 `50` 限幅至 `50`）与 `load_skill({ id })`（出站 `tools` 前缀跨轮恒定、跨重启无状态）；
- 三语言统一 `load_skill` 参数为 `{ id: string }`，允许加载当前对话 `profileAllowedSkills` 在会话冻结快照内的任意技能（含幂等读取已固定技能；非法路径或非法 `SKILL_ID` 返回 `400 invalid-arguments`，不在允许集返回 `404 skill-not-found` 且不泄漏其他技能存在性）；`sideband` 旁路无工具请求不额外注入技能搜索要求。

#### Scenario: 模型调用 load_skill 精确加载目录内技能并拒绝未授权路径猜测
- **WHEN** 目录披露技能 `git-workflow`，模型分别调用 `load_skill({ id: 'git-workflow' })` 与 `load_skill({ id: '../secret' })`
- **THEN** 前者成功返回规范 JSON 技能正文，后者立即返回 `invalid-arguments` 错误回执

#### Scenario: 超预算大目录不静默截断，输出命名空间摘要并支持 prefix 搜索与精确加载
- **WHEN** Profile 通过 `allowedSkills: ['domain/*', 'component/*']` 匹配 35 张技能卡且 `catalogBudgetTokens = 256`，模型先调用 `search_skills({ query: '*', prefix: 'domain/' })`，再调用 `load_skill({ id: 'domain/jvm' })` 与未授权 `load_skill({ id: 'other/hidden' })`
- **THEN** 首轮 Layer 3 输出含 `total="35"` 与 `domain/*`/`component/*` 计数的摘要且首轮已同时挂载 `search_skills` 与 `load_skill`；按前缀搜索仅返回 `domain/` 下未固定技能；加载 `domain/jvm` 成功，加载 `other/hidden` 返回 `skill-not-found`

### Requirement: 技能披露来源随实际消费传播
运行时 SHALL 严格区分 **Prefix 固定技能**（`activeBinding.loadedSkills` → Layer 3 系统提示词）与**运行中按需 `load_skill({ id })`**，确保动态加载技能 **0% 破坏既有历史 Prefix KV Cache**：
- 调用 `load_skill({ id })` SHALL NOT 修改 `activeBinding.loadedSkills`，SHALL NOT 变更 Layer 3 系统提示词，MUST 将技能正文（规范 JSON：`{ id, name, description, content, compatibility?, resources? }`，严禁包含宿主磁盘路径）直接作为当前工具调用的 `role: 'tool'` 尾部回执写入对话历史；
- `load_skill` 回执采用专用内联阈值 **`32 KiB`（`32,768` UTF-8 字节）**：序列化 JSON 回执 `<= 32 KiB` 时一次完整内联返回（其 `call.evidence` 经 `storeEvidence` 持久化为合法 JSON 且不写入调度器 8 KiB `schedule.content`）；超过 `32 KiB` 时将**原始未二次 JSON 编码的技能 `body` UTF-8 字节**经 `addressDisplay` 持久化并挂接标准 `call.continuation`（`p1.<sha256>`），在严格 `<= 8192` 字节的预览 JSON 回执中返回 `{ id, name, description, compatibility?, resources?, truncated: true, artifactRef: p1, totalBytes, nextOffset: previewUtf8Bytes, preview, hint }`（`call.evidence` 仅存该合法 JSON 预览对象），模型按 `offset: nextOffset` 调用 `read_artifact` 即可逐字节无缝拼接出完整技能正文，不再因超过 8 KiB 硬报错 `skill-too-large`；
- 技能加载回执不向对话消息传染业务 `sources` 撤权标签，且可跨冷重启与历史查询确定性读取。

#### Scenario: 加载技能后正常参与后续采样与历史读取
- **WHEN** 模型调用 `load_skill({ id })` 加载允许范围内的技能说明
- **THEN** 技能正文持久记录在对应 `role: 'tool'` 回执中且 `activeBinding.loadedSkills` 不变，后续历史查询与上下文组装均可确定性读取

#### Scenario: 深度对话中途调用 load_skill 保持 System Prompt 逐字节恒定并支持 20 KiB 一次内联与 48 KiB 产物分页
- **WHEN** 已进行多轮推理且开启 `toolScheduling` 的对话在运行中先调用 `load_skill({ id: 'domain/jvm' })`（正文 20 KiB），再调用 `load_skill({ id: 'domain/huge' })`（正文 48 KiB）
- **THEN** 两次调用后下一次出站请求的 `system[0]` 与 `activeBinding.loadedSkills` 与调用前逐字节完全一致（Prefix KV Cache 0% 失效）；20 KiB 技能在 `role: 'tool'` 中一次完整返回且零 `corrupt-session`；48 KiB 技能自动落盘 `p1.<sha256>` 续读产物并返回 `<= 8192` 字节预览与 `nextOffset`，通过 `read_artifact` 从 `nextOffset` 续读拼接后与原 48 KiB 技能正文逐字节一致且每页均 `<= 8192` 字节
