## MODIFIED Requirements

### Requirement: 召回范围属于声明调用的冻结请求
召回 SHALL 严格限定在本次 `ToolCall` 所属会话、当前活动分支祖先路径及目标 `Conversation` 内，绝不跨会话、跨分支或跨对话越权读取：
- **Search 语料与水位快照**：Search 模式仅索引当前活动 `CompactionView` 中 `kind === "compact"` 条目的叶级原子单元 `u_<N>`（按消息/调用级反回声剔除 `recall_context`/`read_artifact` 记录，排除未折叠的 `keep`/`RawTail`）；签名游标 `nextCursor` 采用 5 段格式 `rc1.<mac22>.<wmTag11>.<watermark_b36>.<rank_b36>`，绑定 `(conversationId, wmTag11, query, watermarkMsgIndex, nextRank)`（128 位 MAC + 64 位水位消息指纹），翻页时固定冻结于 `endMsgIndex <= watermarkMsgIndex`，使前向分支上的并发后台压缩（追加更新的 `c_k`）不会令旧游标失效或引发排名抖动；当水位不再位于当前分支 `compact` 跨度内或 `wmTag11` 与当前分支水位消息不符（含 `rewind` 回退到水位之前或新分支覆写重新压缩）时拒绝旧游标并报 `400 invalid-arguments { field: "cursor", reason: "stale-cursor" }`；
- **Range 单元坐标与 MessageSlice 物理索引**：Range 模式基于当前活动分支逻辑叶单元与多代 `summaryRanges` 解析 `u_<N>` / `c_<N>` 坐标（缺失或已回退单元报 `404 recall-not-found`）；MessageSlice 模式基于当前分支稳定的物理 0-based `messageIndex`（及可选 `callId`）读取非 `system` 消息原文、`call.continuation` 底层完整产物或 `call.rawArguments`（跨冷重开与前向压缩持久稳定，已回退或跨对话索引报 `404 recall-not-found`）。

#### Scenario: fork 与并发后台压缩下保持游标稳定与分支严格隔离
- **WHEN** 分支 `A` 在第 1 页搜索拿到 `nextCursor` 后后台异步压缩提交了新的 `c_2`（覆盖更晚消息），随后 `A` 持 `nextCursor` 翻第 2 页；另将 `A` `rewind` 至 `watermarkMsgIndex` 之前形成分支 `B`，并在 `B` 复用旧游标或尝试读取仅存在于 `A` 的 `messageIndex`
- **THEN** `A` 第 2 页零 `404`、零重复零遗漏地完成冻结水位分页；`B` 拒绝旧游标（`stale-cursor`）且对仅属 `A` 的 `messageIndex` 与单元坐标统一报 `404 recall-not-found`

### Requirement: 检索、合成、再交付均复核原材料
在已启用压缩或分支切换的 `Conversation` 中执行上下文召回或产物续读时，运行时 SHALL 严格校验目标原材料确实隶属于当前请求所在的 `Conversation` 分支祖先路径，防止跨分支混入，且 SHALL NOT 执行宿主业务 IAM 撤权拦截。

#### Scenario: 分支回退后召回不会混入已被抛弃旁路分支的历史消息
- **WHEN** 分支 `A` 在第 6 步产生消息 `M6`，回退至第 3 步创建分支 `B` 后触发历史召回（Search、Range 或 MessageSlice）
- **THEN** 分支 `B` 的召回检索与读取范围严格限制在公共前缀 `1..3` 及 `B` 自身后续节点，绝不返回旁路 `M6`
