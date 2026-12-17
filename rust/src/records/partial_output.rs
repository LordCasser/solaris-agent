//! Bounded, display-only cancelled-turn partial output types and streaming buffer (Layer 1).
//!
//! Pure zero-I/O, zero-upward-import data structures for `TurnRecord.partialOutput`
//! (`async-execution-engine@1.2.0` / `session-service@1.4.0`). Partial output is persisted
//! exclusively on `conv:<cid>:turn:<turnId>` for trajectory replay and MUST NEVER enter
//! `conv:<cid>:msg:*`, `llm/projection`, `CompactionView`, or `delegation_settled`.

use serde_json::{Value, json};

/// Independent serialized inner JSON byte cap for `"text"` blocks (`64 KiB`).
pub const MAX_PARTIAL_OUTPUT_TEXT_BYTES: usize = 65_536;

/// Independent serialized inner JSON byte cap for `"reasoning"` blocks (`32 KiB`).
pub const MAX_PARTIAL_OUTPUT_REASONING_BYTES: usize = 32_768;

/// Maximum number of distinct content blocks preserved in `TurnPartialOutput.blocks`.
pub const MAX_PARTIAL_OUTPUT_BLOCKS: usize = 64;

/// A single plain-text display block retained in [`TurnPartialOutput::blocks`].
///
/// Deliberately strips all wire-level reasoning metadata (`signature`, `redactedData`,
/// `encryptedContent`, `reasoningId`, `reasoningFormat`, `reasoningSummary`) and partial
/// tool call fragments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PartialOutputBlock {
    Text { text: String },
    Reasoning { text: String },
}

impl PartialOutputBlock {
    pub fn kind(&self) -> &'static str {
        match self {
            Self::Text { .. } => "text",
            Self::Reasoning { .. } => "reasoning",
        }
    }

    pub fn text(&self) -> &str {
        match self {
            Self::Text { text } | Self::Reasoning { text } => text,
        }
    }

    pub fn to_json(&self) -> Value {
        json!({
            "type": self.kind(),
            "text": self.text(),
        })
    }

    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        if obj.len() != 2 {
            return None;
        }
        let kind = obj.get("type")?.as_str()?;
        let text = obj.get("text")?.as_str()?;
        if text.is_empty() {
            return None;
        }
        match kind {
            "text" => Some(Self::Text {
                text: text.to_owned(),
            }),
            "reasoning" => Some(Self::Reasoning {
                text: text.to_owned(),
            }),
            _ => None,
        }
    }
}

impl From<PartialOutputBlock> for Value {
    fn from(block: PartialOutputBlock) -> Self {
        block.to_json()
    }
}

impl From<&PartialOutputBlock> for Value {
    fn from(block: &PartialOutputBlock) -> Self {
        block.to_json()
    }
}

/// Bounded display-only partial output persisted on a cancelled `TurnRecord`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TurnPartialOutput {
    /// Concatenation of all retained [`PartialOutputBlock::Text`] blocks (`""` if reasoning-only).
    pub text: String,
    /// Non-empty ordered list of retained plain-text blocks (`1..=MAX_PARTIAL_OUTPUT_BLOCKS`).
    pub blocks: Vec<PartialOutputBlock>,
    /// Frozen `request:<requestRef>` that produced this cancelled stream.
    pub request_ref: String,
    /// 1-based attempt number matching `attempt:<requestRef>:<attempt>`.
    pub attempt: u64,
    /// 0-based physical `StoredMessage.index` anchor after cancel commit (`None` -> JSON `null`
    /// when the conversation has `0` committed messages).
    pub after_message_index: Option<u64>,
    /// `true` iff any incoming delta was truncated or dropped due to byte or block caps.
    pub truncated: bool,
}

impl TurnPartialOutput {
    /// Serialize to canonical wire/journal JSON shape.
    ///
    /// Always emits `"afterMessageIndex"` as either an integer or `null` (never omitted).
    pub fn to_json(&self) -> Value {
        json!({
            "text": self.text,
            "blocks": self.blocks.iter().map(PartialOutputBlock::to_json).collect::<Vec<_>>(),
            "requestRef": self.request_ref,
            "attempt": self.attempt,
            "afterMessageIndex": self.after_message_index,
            "truncated": self.truncated,
        })
    }

    pub fn from_json(value: &Value) -> Option<Self> {
        let obj = value.as_object()?;
        let text = obj.get("text")?.as_str()?.to_owned();
        let blocks_arr = obj.get("blocks")?.as_array()?;
        if blocks_arr.is_empty() || blocks_arr.len() > MAX_PARTIAL_OUTPUT_BLOCKS {
            return None;
        }
        let mut blocks = Vec::with_capacity(blocks_arr.len());
        for item in blocks_arr {
            blocks.push(PartialOutputBlock::from_json(item)?);
        }
        let request_ref = obj
            .get("requestRef")?
            .as_str()
            .filter(|s| !s.is_empty())?
            .to_owned();
        let attempt = obj.get("attempt")?.as_u64().filter(|&n| n >= 1)?;
        let after_message_index = match obj.get("afterMessageIndex")? {
            Value::Null => None,
            v => Some(v.as_u64()?),
        };
        let truncated = obj.get("truncated")?.as_bool()?;
        Some(Self {
            text,
            blocks,
            request_ref,
            attempt,
            after_message_index,
            truncated,
        })
    }
}

impl From<TurnPartialOutput> for Value {
    fn from(out: TurnPartialOutput) -> Self {
        out.to_json()
    }
}

impl From<&TurnPartialOutput> for Value {
    fn from(out: &TurnPartialOutput) -> Self {
        out.to_json()
    }
}

/// Pre-commit draft frozen when a streaming attempt is aborted by `cancel` or `terminate`,
/// before the conversation's final `messageCount` (`afterMessageIndex`) is known.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct TurnPartialOutputDraft {
    pub(crate) text: String,
    pub(crate) blocks: Vec<PartialOutputBlock>,
    pub(crate) request_ref: String,
    pub(crate) attempt: u64,
    pub(crate) truncated: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum BlockKind {
    Text,
    Reasoning,
}

impl BlockKind {
    fn from_str(kind: &str) -> Option<Self> {
        match kind {
            "text" => Some(Self::Text),
            "reasoning" => Some(Self::Reasoning),
            _ => None,
        }
    }
}

struct BufferedBlock {
    kind: BlockKind,
    block_index: u64,
    text: String,
}

/// Exact serialized inner JSON byte length of `s` (excluding surrounding quotes).
pub(crate) fn serialized_inner_json_bytes(s: &str) -> usize {
    serde_json::to_string(s)
        .expect("JSON string serialization cannot fail")
        .len()
        .saturating_sub(2)
}

fn floor_char_boundary(s: &str, mut idx: usize) -> usize {
    if idx >= s.len() {
        return s.len();
    }
    while idx > 0 && !s.is_char_boundary(idx) {
        idx -= 1;
    }
    idx
}

/// Extract the longest valid UTF-8 prefix of `s` whose serialized inner JSON byte length
/// is `<= max_bytes`, using binary search over UTF-8 char boundaries.
fn serialized_prefix(s: &str, max_bytes: usize) -> &str {
    if max_bytes == 0 || s.is_empty() {
        return "";
    }
    // Every UTF-8 byte serializes to >= 1 JSON byte, so the answer cannot exceed `max_bytes`
    // raw UTF-8 bytes even on multi-megabyte incoming chunks.
    let upper = floor_char_boundary(s, max_bytes);
    let candidate = &s[..upper];
    if serialized_inner_json_bytes(candidate) <= max_bytes {
        return candidate;
    }

    let mut offsets: Vec<usize> = candidate.char_indices().map(|(i, _)| i).collect();
    offsets.push(candidate.len());

    let mut lo = 0usize;
    let mut hi = offsets.len() - 1;
    while lo + 1 < hi {
        let mid = lo + (hi - lo) / 2;
        if serialized_inner_json_bytes(&candidate[..offsets[mid]]) <= max_bytes {
            lo = mid;
        } else {
            hi = mid;
        }
    }
    &candidate[..offsets[lo]]
}

/// Streaming-time bounded buffer enforcing independent `text` (`64 KiB`) and `reasoning`
/// (`32 KiB`) serialized-JSON byte budgets, `64`-block cap, and strict prefix monotonicity.
pub(crate) struct PartialOutputBuffer {
    request_ref: String,
    attempt: u64,
    blocks: Vec<BufferedBlock>,
    text_bytes: usize,
    reasoning_bytes: usize,
    text_exhausted: bool,
    reasoning_exhausted: bool,
    truncated: bool,
}

impl PartialOutputBuffer {
    pub(crate) fn new(request_ref: String, attempt: u64) -> Self {
        Self {
            request_ref,
            attempt,
            blocks: Vec::new(),
            text_bytes: 0,
            reasoning_bytes: 0,
            text_exhausted: false,
            reasoning_exhausted: false,
            truncated: false,
        }
    }

    pub(crate) fn push(&mut self, kind: &str, block_index: u64, text: &str) {
        if text.is_empty() {
            return;
        }
        let Some(block_kind) = BlockKind::from_str(kind) else {
            return;
        };

        let exhausted = match block_kind {
            BlockKind::Text => self.text_exhausted,
            BlockKind::Reasoning => self.reasoning_exhausted,
        };
        if exhausted {
            self.truncated = true;
            return;
        }

        let can_merge = self
            .blocks
            .last()
            .is_some_and(|b| b.kind == block_kind && b.block_index == block_index);
        if !can_merge && self.blocks.len() >= MAX_PARTIAL_OUTPUT_BLOCKS {
            self.truncated = true;
            return;
        }

        let (used, cap) = match block_kind {
            BlockKind::Text => (self.text_bytes, MAX_PARTIAL_OUTPUT_TEXT_BYTES),
            BlockKind::Reasoning => (self.reasoning_bytes, MAX_PARTIAL_OUTPUT_REASONING_BYTES),
        };
        let remaining = cap.saturating_sub(used);

        // Fast-path overflow check on raw UTF-8 length before serializing huge chunks,
        // then compute exact serialized inner JSON bytes.
        let (to_append, added_bytes) = if text.len() > remaining {
            self.truncated = true;
            match block_kind {
                BlockKind::Text => self.text_exhausted = true,
                BlockKind::Reasoning => self.reasoning_exhausted = true,
            }
            let prefix = serialized_prefix(text, remaining);
            if prefix.is_empty() {
                return;
            }
            let bytes = serialized_inner_json_bytes(prefix);
            (prefix, bytes)
        } else {
            let chunk_bytes = serialized_inner_json_bytes(text);
            if chunk_bytes <= remaining {
                (text, chunk_bytes)
            } else {
                self.truncated = true;
                match block_kind {
                    BlockKind::Text => self.text_exhausted = true,
                    BlockKind::Reasoning => self.reasoning_exhausted = true,
                }
                let prefix = serialized_prefix(text, remaining);
                if prefix.is_empty() {
                    return;
                }
                let bytes = serialized_inner_json_bytes(prefix);
                (prefix, bytes)
            }
        };

        match block_kind {
            BlockKind::Text => self.text_bytes = self.text_bytes.saturating_add(added_bytes),
            BlockKind::Reasoning => {
                self.reasoning_bytes = self.reasoning_bytes.saturating_add(added_bytes);
            }
        }

        if can_merge {
            if let Some(last) = self.blocks.last_mut() {
                last.text.push_str(to_append);
            }
        } else {
            self.blocks.push(BufferedBlock {
                kind: block_kind,
                block_index,
                text: to_append.to_owned(),
            });
        }
    }

    pub(crate) fn finalize(&self) -> Option<TurnPartialOutputDraft> {
        if self.blocks.is_empty() {
            return None;
        }
        let mut blocks = Vec::with_capacity(self.blocks.len());
        let mut text = String::new();
        for b in &self.blocks {
            match b.kind {
                BlockKind::Text => {
                    text.push_str(&b.text);
                    blocks.push(PartialOutputBlock::Text {
                        text: b.text.clone(),
                    });
                }
                BlockKind::Reasoning => {
                    blocks.push(PartialOutputBlock::Reasoning {
                        text: b.text.clone(),
                    });
                }
            }
        }
        Some(TurnPartialOutputDraft {
            text,
            blocks,
            request_ref: self.request_ref.clone(),
            attempt: self.attempt,
            truncated: self.truncated,
        })
    }
}

/// Bind a frozen [`TurnPartialOutputDraft`] to the conversation's final committed `message_count`.
pub(crate) fn materialize(draft: TurnPartialOutputDraft, message_count: u64) -> TurnPartialOutput {
    TurnPartialOutput {
        text: draft.text,
        blocks: draft.blocks,
        request_ref: draft.request_ref,
        attempt: draft.attempt,
        after_message_index: message_count.checked_sub(1),
        truncated: draft.truncated,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn empty_buffer_finalizes_to_none() {
        let mut buf = PartialOutputBuffer::new("req_empty".into(), 1);
        buf.push("text", 0, "");
        buf.push("reasoning", 0, "");
        buf.push("unknown", 0, "ignored");
        assert!(buf.finalize().is_none());
    }

    #[test]
    fn merges_consecutive_same_kind_and_block_index_and_separates_distinct_blocks() {
        let mut buf = PartialOutputBuffer::new("req_1".into(), 2);
        buf.push("reasoning", 0, "step ");
        buf.push("reasoning", 0, "1");
        buf.push("text", 1, "Hello ");
        buf.push("text", 1, "world");
        buf.push("text", 2, "!");

        let draft = buf.finalize().expect("non-empty draft");
        assert_eq!(draft.text, "Hello world!");
        assert_eq!(draft.request_ref, "req_1");
        assert_eq!(draft.attempt, 2);
        assert!(!draft.truncated);
        assert_eq!(
            draft.blocks,
            vec![
                PartialOutputBlock::Reasoning {
                    text: "step 1".into(),
                },
                PartialOutputBlock::Text {
                    text: "Hello world".into(),
                },
                PartialOutputBlock::Text { text: "!".into() },
            ]
        );

        let mat = materialize(draft, 3);
        assert_eq!(mat.after_message_index, Some(2));
        let j = mat.to_json();
        assert_eq!(j["afterMessageIndex"], json!(2));
        assert_eq!(j["text"], json!("Hello world!"));
        assert_eq!(TurnPartialOutput::from_json(&j), Some(mat));
    }

    #[test]
    fn reasoning_only_produces_empty_text_and_zero_messages_serializes_null_anchor() {
        let mut buf = PartialOutputBuffer::new("req_r".into(), 1);
        buf.push("reasoning", 0, "deep thought");
        let draft = buf.finalize().expect("draft");
        assert_eq!(draft.text, "");
        assert_eq!(
            draft.blocks,
            vec![PartialOutputBlock::Reasoning {
                text: "deep thought".into(),
            }]
        );

        let mat = materialize(draft, 0);
        assert_eq!(mat.after_message_index, None);
        let j = mat.to_json();
        assert!(
            j.as_object()
                .unwrap()
                .contains_key("afterMessageIndex"),
            "afterMessageIndex key must always be serialized"
        );
        assert_eq!(j["afterMessageIndex"], Value::Null);
        assert_eq!(j["text"], json!(""));
        assert_eq!(TurnPartialOutput::from_json(&j), Some(mat));
    }

    #[test]
    fn independent_text_and_reasoning_budgets_never_starve_each_other() {
        let mut buf = PartialOutputBuffer::new("req_indep".into(), 1);
        let huge_reasoning = "r".repeat(MAX_PARTIAL_OUTPUT_REASONING_BYTES + 10_000);
        buf.push("reasoning", 0, &huge_reasoning);
        buf.push("reasoning", 0, "tail_ignored");
        buf.push("text", 1, &"t".repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES));

        let draft = buf.finalize().expect("draft");
        assert!(draft.truncated);
        assert_eq!(draft.blocks.len(), 2);
        assert_eq!(
            serialized_inner_json_bytes(draft.blocks[0].text()),
            MAX_PARTIAL_OUTPUT_REASONING_BYTES
        );
        assert_eq!(
            serialized_inner_json_bytes(draft.blocks[1].text()),
            MAX_PARTIAL_OUTPUT_TEXT_BYTES
        );
        assert_eq!(draft.text.len(), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
    }

    #[test]
    fn strict_prefix_monotonicity_with_multibyte_emoji_and_cjk() {
        let mut buf = PartialOutputBuffer::new("req_mono".into(), 1);
        // Leave exactly 2 bytes remaining in the text budget.
        let fill = "a".repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES - 2);
        buf.push("text", 0, &fill);
        // 3-byte CJK + 4-byte emoji cannot fit in 2 remaining bytes -> truncated + exhausted!
        buf.push("text", 0, "中😀");
        // Subsequent 1-byte ASCII MUST be ignored (strict prefix monotonicity!).
        buf.push("text", 0, "x");
        // Reasoning still has its full independent budget.
        buf.push("reasoning", 1, "思考😀");

        let draft = buf.finalize().expect("draft");
        assert!(draft.truncated);
        assert_eq!(draft.text, fill);
        assert_eq!(draft.blocks.len(), 2);
        assert_eq!(draft.blocks[1].text(), "思考😀");
    }

    #[test]
    fn exact_cap_without_overflow_keeps_truncated_false_until_extra_chunk_arrives() {
        let mut buf = PartialOutputBuffer::new("req_exact".into(), 1);
        buf.push("text", 0, &"a".repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES));
        let d1 = buf.finalize().expect("draft");
        assert!(!d1.truncated);
        assert_eq!(d1.text.len(), MAX_PARTIAL_OUTPUT_TEXT_BYTES);

        // One extra byte triggers truncation without opening an empty block.
        buf.push("text", 1, "z");
        let d2 = buf.finalize().expect("draft");
        assert!(d2.truncated);
        assert_eq!(d2.blocks.len(), 1);
        assert_eq!(d2.text.len(), MAX_PARTIAL_OUTPUT_TEXT_BYTES);
    }

    #[test]
    fn nul_escape_worst_case_stays_strictly_within_serialized_json_budget() {
        let mut buf = PartialOutputBuffer::new("req_nul".into(), 1);
        // Each `\u{0000}` expands 6x to `\u0000` in JSON!
        let nuls_text = "\u{0000}".repeat(20_000);
        let nuls_reasoning = "\u{0000}".repeat(10_000);
        buf.push("reasoning", 0, &nuls_reasoning);
        buf.push("text", 1, &nuls_text);

        let draft = buf.finalize().expect("draft");
        assert!(draft.truncated);
        let r_ser = serialized_inner_json_bytes(draft.blocks[0].text());
        let t_ser = serialized_inner_json_bytes(draft.blocks[1].text());
        assert!(r_ser <= MAX_PARTIAL_OUTPUT_REASONING_BYTES);
        assert_eq!(r_ser, (MAX_PARTIAL_OUTPUT_REASONING_BYTES / 6) * 6);
        assert!(t_ser <= MAX_PARTIAL_OUTPUT_TEXT_BYTES);
        assert_eq!(t_ser, (MAX_PARTIAL_OUTPUT_TEXT_BYTES / 6) * 6);

        let mat = materialize(draft, 1);
        let total_json_bytes = serde_json::to_string(&mat.to_json()).unwrap().len();
        assert!(
            total_json_bytes < 175_000,
            "worst-case partialOutput serialized size must stay well below 512 KiB: {total_json_bytes}"
        );
    }

    #[test]
    fn block_cap_64_drops_new_blocks_and_sets_truncated_while_allowing_tail_merge() {
        let mut buf = PartialOutputBuffer::new("req_blocks".into(), 1);
        for i in 0..MAX_PARTIAL_OUTPUT_BLOCKS {
            let kind = if i % 2 == 0 { "reasoning" } else { "text" };
            buf.push(kind, i as u64, "a");
        }
        assert!(!buf.finalize().unwrap().truncated);

        // Merging into block 63 (same kind "text" & block_index 63) still succeeds without truncating.
        buf.push("text", (MAX_PARTIAL_OUTPUT_BLOCKS - 1) as u64, "b");
        let before_overflow = buf.finalize().unwrap();
        assert!(!before_overflow.truncated);
        assert_eq!(before_overflow.blocks.len(), MAX_PARTIAL_OUTPUT_BLOCKS);
        assert_eq!(before_overflow.blocks.last().unwrap().text(), "ab");

        // Opening a 65th block is rejected and sets truncated = true.
        buf.push("reasoning", MAX_PARTIAL_OUTPUT_BLOCKS as u64, "c");
        let after_overflow = buf.finalize().unwrap();
        assert!(after_overflow.truncated);
        assert_eq!(after_overflow.blocks.len(), MAX_PARTIAL_OUTPUT_BLOCKS);
    }

    #[test]
    fn multibyte_boundary_prefix_splits_cleanly_at_char_boundary() {
        let mut buf = PartialOutputBuffer::new("req_utf8".into(), 1);
        // 3 bytes per char; fill up to MAX - 5, then push "你🎉好" (3 + 4 + 3 = 10 bytes).
        // Only "你" (3 bytes) fits in 5 remaining bytes; "🎉" (4 bytes) overflows 2 remaining bytes.
        let fill = "a".repeat(MAX_PARTIAL_OUTPUT_TEXT_BYTES - 5);
        buf.push("text", 0, &fill);
        buf.push("text", 0, "你🎉好");
        buf.push("text", 0, "!");

        let draft = buf.finalize().expect("draft");
        assert!(draft.truncated);
        assert_eq!(draft.text, format!("{fill}你"));
        assert_eq!(
            serialized_inner_json_bytes(&draft.text),
            MAX_PARTIAL_OUTPUT_TEXT_BYTES - 2
        );
    }
}
