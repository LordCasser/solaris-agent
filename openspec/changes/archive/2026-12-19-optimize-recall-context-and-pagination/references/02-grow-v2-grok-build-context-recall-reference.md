# Grow v2（Grok Build）原版 `context_recall.rs` 算法基线与源码摘录

> **来源基线**：`LordCasser/grow@db3c9bb80` → `crates/codegen/shell/src/session/actor/context_recall.rs`（共 1,340 行；该模块在 Grow v3 切换至 `solaris-agent` 内核时退役）。
> 将其关键常量、混合检索排序、中文分词、双端预算护栏与强引文校验逻辑摘录于此，供 Solaris SDK 侧独立设计时参考。

## 1. 核心预算与限流常量

原版实现严格同时约束**传给辅助合成模型的归档预算**与**返回给父会话的工具回执预算**，绝不允许单次 Recall 撑爆父会话窗口：

```rust
const CONTEXT_RECALL_TIMEOUT: Duration = Duration::from_secs(120);
const MAX_ARCHIVE_ITEM_CHARS: usize = 12_000;      // 单条归档消息中间截断上限（truncate_middle）
const MAX_ARCHIVE_BUDGET_TOKENS: u64 = 120_000;    // 辅助合成请求可装载的最大归档证据 Token
const MAX_NEED_CONTEXT_TOKENS: u64 = 8_000;        // 辅助合成请求附带的当前主会话近期需求上下文上限
const MAX_RECALL_OUTPUT_TOKENS: u64 = 2_048;       // 返回给父会话的最大结果 Token（约 6~8 KiB！）
const MIN_RECALL_OUTPUT_TOKENS: u64 = 256;         // 父会话连 256 Token 都放不下时直接 fail-closed
const MIN_RECALL_ARCHIVE_TOKENS: u64 = 2_000;
const MAX_RECALL_SYNTHESIS_ATTEMPTS: usize = 3;    // 含至多 1 次 JSON 格式纠错 + 1 次 need_more 改写检索
const MAX_RECALLED_TOPIC_CHARS: usize = 240;
```

父会话安全余量计算（确保 Recall 返回后父会话至少还有窗口 `5%`［`2,048..16,384` Tokens］用于下一轮采样）：

```rust
pub(crate) fn context_recall_max_context_tokens(context_window: u64) -> u64 {
    let next_turn_reserve = context_window.saturating_div(20).clamp(2_048, 16_384);
    context_window.saturating_sub(next_turn_reserve)
}

fn context_recall_output_budget(
    context_window: u64,
    parent_tokens: u64,
    wrapper_tokens: u64,
) -> Option<u32> {
    let budget = context_recall_max_context_tokens(context_window)
        .saturating_sub(parent_tokens)
        .saturating_sub(wrapper_tokens)
        .min(MAX_RECALL_OUTPUT_TOKENS);
    (budget >= MIN_RECALL_OUTPUT_TOKENS).then_some(budget as u32)
}
```

## 2. 闭合因果单元切分与“反衍生回声室”过滤

1. **闭合因果单元（Causal `RecallUnit`）**：
   - 每个 `RecallUnit` 由一条真实 `User` prompt 开启，或由一条含 `tool_calls` 的 `Assistant` 消息及其配对的全部 `ToolResult` 闭合组成，**绝不从工具调用与结果中间切开**。
   - **仅检索已完全卸载（Unloaded / Compacted）的闭合单元**：`unit.closure_surface_ids.iter().all(|id| unloaded.contains(id))`，绝不浪费预算去检索仍然留在当前主上下文活跃尾部（Live Tail）的消息。
   - **剔除私有 Reasoning 与常驻 System Prompt**：避免浪费预算以及防止历史指令混入不可信证据通道。
2. **反衍生污染过滤（`!unit.contains_recall_derivative`）**：
   - 收集分支上所有历史 `context_recall` 工具调用的 `call_id`（含工具重命名映射），将包含 `context_recall` 调用或结果的整个因果单元从候选池彻底剔除，**防止后续检索把前一次 Recall 的派生摘要当成原始证据形成递归回声室**。

## 3. 中英文混合分词、四级检索排序与 `±1` 因果邻项扩展

```rust
fn recall_terms(query: &str) -> Vec<String> {
    let mut terms = BTreeSet::new();
    for token in query
        .to_lowercase()
        .split(|character: char| !character.is_alphanumeric())
        .filter(|token| token.chars().count() >= 2)
    {
        terms.insert(token.to_owned());
        let chars = token.chars().collect::<Vec<_>>();
        // 对中文等非 ASCII 连续词自动补充 2-gram 双字滑窗，显著改善无空格语言召回率
        if chars.iter().any(|character| !character.is_ascii()) && chars.len() > 2 {
            for pair in chars.windows(2) {
                terms.insert(pair.iter().collect());
            }
        }
    }
    terms.into_iter().collect()
}
```

排序优先级与 `±1` 邻项扩展逻辑：
1. **四级字典序打分**：
   - 第一优先级：`exact_match`（完整小写 query 子串精确命中）；
   - 第二优先级：`term_hits`（命中的去重词项/中文 bigram 数量）；
   - 第三优先级：`bm25_score`（基于扩展词项语料计算的 BM25 得分）；
   - 第四优先级：**`unit_index` 倒序（越靠后的较新单元越优先，天然偏向最新更正）**。
2. **两阶段装箱 + 1-Hop 邻项补全（`match_index ± 1`）**：
   - Pass 1：按上述排名依次将命中单元装入 `token_budget`；
   - Pass 2：若预算仍有剩余，按排名顺序为每个命中单元尝试装入其**前驱与后继紧邻单元（`match_index - 1` 与 `match_index + 1`）**；
   - Pass 3：最终按 `BTreeSet<usize>` **恢复原始时间正序**拼接输出，使“提问/初测 → 报错 → 紧邻下一步更正”在证据流中保持完整因果顺序。

## 4. 纯净隔离式 Sideband 合成与强引文校验

- **不携带主会话全量前缀与工具表**：合成请求仅含两条消息 `[System(CONTEXT_RECALL_SYSTEM_PROMPT), User(query + need_context(<=8K tok) + selected_candidates)]`，`tools = []`，极大降低单次合成输入成本与超窗概率。
- **结构化状态机与本地反幻觉硬校验**：
  ```json
  {
    "status": "found | not_found | ambiguous | need_more",
    "recalled_topic": "...",
    "recalled_content": "...",
    "evidence_candidate_ids": ["c12", "c13"],
    "refine_queries": ["..."]
  }
  ```
  - 本地 `parse_recall_synthesis` 强制校验：`evidence_candidate_ids` 无重复且 **100% 属于本次实际传入的 `archive.candidates` 键集合**（模型若凭印象编造未在候选集中的 ID 会直接校验失败并触发纠错重试）；
  - 当关键词同义改写导致首轮未命中关键更正时，模型可返回一次 `status: "need_more"` + 最多 4 条 `refine_queries`，引擎拼接改写词重新跑一轮本地混合检索后再合成。

## 5. 原版方案的历史局限（即本次 Solaris 演进可超越之处）

1. **缺少 0-LLM-Call 快速通道与确定性分页精读**：原版每次调用只要有候选就必须发起 1~2 次 LLM Sideband 请求（增加数秒延迟与费用），且主模型只能拿到转述后的 `recalled_content`，拿不到按单元/按消息偏移直接翻页核对字面量（如正则、哈希、多行代码 diff、长日志后半段）的分页游标。
2. **未区分字段权重（普通 BM25 而非 BM25F）**：原版把 `user`、`assistant`、`tool call`、`tool result(truncate_middle 12K)` 拼成单一字符串算 BM25，大体积工具输出的高词频仍可能压过简短的用户口头约定。
3. **压缩摘要本身未暴露单元微骨架（Unit Spine）**：主模型在调用前看不到已压缩区间的单元地图。

将 **Solaris 的 `u_k / c_k` 0-call 原文寻址优势**、**`encode_artifact_page` 的 UTF-8 二分无损字节分页** 与 **上述混合检索 + 工具折叠 + 可选纯净引文校验合成** 结合，即可同时解决准确率、上下文膨胀与超长内容按需分页获取三大问题。
