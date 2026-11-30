# Layer 4 架构设计：闭合单元寻址、选择性跨度压缩与双水位单飞协同

## 1. Gall 定律演进验证：`sideband` 的旗舰级上层应用

Layer 4 没有为压缩另起炉灶造一套采样与持久化旁路，而是纯粹作为 Layer 3 `conversation.sideband` 原语的一个声明式配方（Recipe）落地：
- `directivePrompt` = 带有 `[u_1..u_N]` 单元边界标注的压缩导向提示词（支持宿主自定义 `compaction.prompt`）；
- `outputSchema` = `CompactionPlanSchema`；
- `onComplete` = 分区完整性校验 + 净 Token 缩减校验 + `commit.commitCompactionView(view)`。

这一分层直接印证了底层 `sideband` 抽象的自洽性与复用威力。

## 2. 核心跨语言架构决策

### 2.1 闭合上下文单元（`ContextUnit`）切分规则
`ContextManager` 在构建逻辑历史索引时，将原始消息流确定性归并为不可分割的 `ContextUnit` 序列 `u_1, u_2, ..., u_N`：
- 单条外部宿主 `role: 'user'` 消息构成独立单元；
- 一条包含 `tool_calls` 的 `assistant` 消息及其对应的全部原序 `role: 'tool'` 回执（含 `synthetic: true` 合成交互对）以及紧随该步的后台工具结果交付块，共同构成单个不可拆分的闭合单元；
- 不含 `tool_calls` 的最终 `assistant` 回复构成独立单元；
- 先前已被折叠生成的合成压缩锚点块本身也可作为新一代压缩输入中的单个逻辑单元参与二次递进压缩（Multi-Generation Compaction）。

### 2.2 `CompactionPlanSchema` 精确划分校验不变量
模型输出的 `spans` 数组在采纳落盘前必须通过三道硬校验：
1. **首尾覆盖与连续无重叠**：首个区间起点必为 `u_1`，末个区间终点必为快照末端 `u_N`，相邻区间满足 `prev.endUnitIndex + 1 === next.startUnitIndex`，严禁遗漏或重叠任何闭合单元；
2. **协议合法性**：每个 `keep` 区间直接映射回原闭合单元集合（天然保持内部 `assistant -> tool` 配对完整），每个 `compact` 区间物化为携带被折叠单元范围元数据 `[startUnitId..endUnitId]`（供 `recall_context` 精确定位）的结构化上下文摘要锚点；
3. **正向净收益保护**：物化后的新投影预估 Token 总量必须实质低于原前缀（防止劣质膨胀摘要反而挤爆窗口），校验不通过时丢弃本次候选并保留原视图安全运行。

### 2.3 无锁尾部拼接与双水位单飞协同
- **追赶拼接零丢失**：当异步压缩在 `snapshotSeq = K` 处采样期间，前台主流程可能已继续向前推进到了 `seq = K + M`。当 `CompactionView(coveredThroughSeq = K)` 落盘后，下一次 `BoundaryCommit` 组装模型上下文时，自动执行确定性拼接：`CompactionView(<= K) + RawUnits(K + 1 .. K + M)`，主流程期间新增的每一条消息与工具结果零丢失！
- **单飞去重（Single-Flight Deduplication）**：每个 `Conversation` 最多同时存在一个活跃压缩任务 `inFlightCompaction`。若 `0.75` 水位触发的后台压缩尚未完成，前台因突入大载荷撞上 `0.95` `BlockingCompact` 水位，`ReActLoop` 直接 `await` 该在途 `inFlightCompaction` Promise，若完成后窗口回落至安全线内立即放行采样，绝不并发发出第二次冗余压缩请求。
