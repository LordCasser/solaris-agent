package records_test

import (
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func TestPartialOutputBuffer_TextAndReasoningMergeAndConcat(t *testing.T) {
	buf := records.NewPartialOutputBuffer("req-1", 1)
	buf.Push("reasoning", 0, "step 1: ")
	buf.Push("reasoning", 0, "analyze")
	buf.Push("text", 1, "Hello, ")
	buf.Push("text", 1, "world")
	buf.Push("reasoning", 2, "double check")
	buf.Push("text", 3, "!")

	draft := buf.Finalize()
	if draft == nil {
		t.Fatal("Finalize() = nil, want non-nil draft")
	}
	if draft.RequestRef != "req-1" || draft.Attempt != 1 || draft.Truncated {
		t.Fatalf("unexpected draft metadata: %+v", draft)
	}
	if draft.Text != "Hello, world!" {
		t.Fatalf("draft.Text = %q, want %q", draft.Text, "Hello, world!")
	}
	wantBlocks := []records.PartialOutputBlock{
		{Type: "reasoning", Text: "step 1: analyze"},
		{Type: "text", Text: "Hello, world"},
		{Type: "reasoning", Text: "double check"},
		{Type: "text", Text: "!"},
	}
	if len(draft.Blocks) != len(wantBlocks) {
		t.Fatalf("len(draft.Blocks) = %d, want %d (%+v)", len(draft.Blocks), len(wantBlocks), draft.Blocks)
	}
	for i, want := range wantBlocks {
		if draft.Blocks[i] != want {
			t.Fatalf("draft.Blocks[%d] = %+v, want %+v", i, draft.Blocks[i], want)
		}
	}

	po := records.MaterializeTurnPartialOutput(draft, 3)
	if po == nil || po.AfterMessageIndex == nil || *po.AfterMessageIndex != 2 {
		t.Fatalf("AfterMessageIndex = %v, want 2", po)
	}
}

func TestPartialOutputBuffer_ReasoningOnly(t *testing.T) {
	buf := records.NewPartialOutputBuffer("req-reason", 2)
	buf.Push("reasoning", 0, "thinking ")
	buf.Push("reasoning", 0, "deeply")

	draft := buf.Finalize()
	if draft == nil {
		t.Fatal("Finalize() = nil, want reasoning-only draft")
	}
	if draft.Text != "" {
		t.Fatalf("reasoning-only draft.Text = %q, want empty string", draft.Text)
	}
	if len(draft.Blocks) != 1 || draft.Blocks[0] != (records.PartialOutputBlock{Type: "reasoning", Text: "thinking deeply"}) {
		t.Fatalf("unexpected blocks: %+v", draft.Blocks)
	}
	if draft.Truncated {
		t.Fatal("expected Truncated=false")
	}

	po := records.MaterializeTurnPartialOutput(draft, 1)
	raw, err := json.Marshal(po)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	s := string(raw)
	if !strings.Contains(s, `"text":""`) || !strings.Contains(s, `"afterMessageIndex":0`) || !strings.Contains(s, `"truncated":false`) {
		t.Fatalf("unexpected JSON output: %s", s)
	}
}

func TestPartialOutputBuffer_IndependentBudgets64KiBTextAnd32KiBReasoning(t *testing.T) {
	t.Run("ExactCapNotTruncated", func(t *testing.T) {
		buf := records.NewPartialOutputBuffer("req-exact", 1)
		buf.Push("reasoning", 0, strings.Repeat("r", records.MaxPartialOutputReasoningBytes))
		buf.Push("text", 1, strings.Repeat("t", records.MaxPartialOutputTextBytes))

		draft := buf.Finalize()
		if draft == nil {
			t.Fatal("Finalize() = nil")
		}
		if draft.Truncated {
			t.Fatal("exact budget fill MUST NOT set Truncated=true")
		}
		if util.SerializedInnerJSONBytes(draft.Blocks[0].Text) != records.MaxPartialOutputReasoningBytes {
			t.Fatalf("reasoning bytes = %d, want %d", util.SerializedInnerJSONBytes(draft.Blocks[0].Text), records.MaxPartialOutputReasoningBytes)
		}
		if util.SerializedInnerJSONBytes(draft.Blocks[1].Text) != records.MaxPartialOutputTextBytes {
			t.Fatalf("text bytes = %d, want %d", util.SerializedInnerJSONBytes(draft.Blocks[1].Text), records.MaxPartialOutputTextBytes)
		}

		// One extra byte of reasoning flips Truncated=true while leaving text untouched.
		buf.Push("reasoning", 0, "x")
		draft2 := buf.Finalize()
		if !draft2.Truncated {
			t.Fatal("expected Truncated=true after 1 byte over reasoning cap")
		}
		if len(draft2.Blocks[0].Text) != records.MaxPartialOutputReasoningBytes {
			t.Fatalf("reasoning len grew past cap: %d", len(draft2.Blocks[0].Text))
		}
		if len(draft2.Blocks[1].Text) != records.MaxPartialOutputTextBytes {
			t.Fatalf("text len mutated: %d", len(draft2.Blocks[1].Text))
		}
	})

	t.Run("ReasoningOverflowDoesNotCrowdOutText", func(t *testing.T) {
		buf := records.NewPartialOutputBuffer("req-indep-1", 1)
		buf.Push("reasoning", 0, strings.Repeat("R", records.MaxPartialOutputReasoningBytes+10_000))
		buf.Push("text", 1, "complete visible answer")

		draft := buf.Finalize()
		if draft == nil || !draft.Truncated {
			t.Fatalf("expected truncated draft, got %+v", draft)
		}
		if len(draft.Blocks) != 2 {
			t.Fatalf("len(Blocks) = %d, want 2", len(draft.Blocks))
		}
		if util.SerializedInnerJSONBytes(draft.Blocks[0].Text) != records.MaxPartialOutputReasoningBytes {
			t.Fatalf("reasoning bytes = %d, want %d", util.SerializedInnerJSONBytes(draft.Blocks[0].Text), records.MaxPartialOutputReasoningBytes)
		}
		if draft.Text != "complete visible answer" || draft.Blocks[1].Text != "complete visible answer" {
			t.Fatalf("text was crowded out by reasoning overflow: %q", draft.Text)
		}
	})

	t.Run("TextOverflowDoesNotCrowdOutReasoning", func(t *testing.T) {
		buf := records.NewPartialOutputBuffer("req-indep-2", 1)
		buf.Push("text", 0, strings.Repeat("T", records.MaxPartialOutputTextBytes+5_000))
		buf.Push("reasoning", 1, "still retained reasoning")

		draft := buf.Finalize()
		if draft == nil || !draft.Truncated {
			t.Fatalf("expected truncated draft, got %+v", draft)
		}
		if len(draft.Blocks) != 2 {
			t.Fatalf("len(Blocks) = %d, want 2", len(draft.Blocks))
		}
		if util.SerializedInnerJSONBytes(draft.Text) != records.MaxPartialOutputTextBytes {
			t.Fatalf("text bytes = %d, want %d", util.SerializedInnerJSONBytes(draft.Text), records.MaxPartialOutputTextBytes)
		}
		if draft.Blocks[1].Text != "still retained reasoning" {
			t.Fatalf("reasoning was crowded out by text overflow: %q", draft.Blocks[1].Text)
		}
	})
}

func TestPartialOutputBuffer_StrictPrefixMonotonicityMultiByteEmojiAndCJK(t *testing.T) {
	t.Run("EmojiBoundaryLocksTextKind", func(t *testing.T) {
		buf := records.NewPartialOutputBuffer("req-emoji", 1)
		// Leave exactly 2 bytes of text budget remaining.
		buf.Push("text", 0, strings.Repeat("a", records.MaxPartialOutputTextBytes-2))
		// 4-byte emoji cannot fit in 2 bytes -> truncates to empty, marks text exhausted.
		buf.Push("text", 0, "🚀tail")
		// Subsequent 1-byte ASCII chunk MUST be dropped (strict prefix monotonicity).
		buf.Push("text", 0, "z")
		// Reasoning budget remains independent and usable.
		buf.Push("reasoning", 1, "still ok")

		draft := buf.Finalize()
		if draft == nil || !draft.Truncated {
			t.Fatalf("expected truncated draft, got %+v", draft)
		}
		if len(draft.Text) != records.MaxPartialOutputTextBytes-2 {
			t.Fatalf("text len = %d, want %d (must not skip over 🚀 to append 'z')", len(draft.Text), records.MaxPartialOutputTextBytes-2)
		}
		if !utf8.ValidString(draft.Text) {
			t.Fatal("truncated text is not valid UTF-8")
		}
		if len(draft.Blocks) != 2 || draft.Blocks[1].Type != "reasoning" || draft.Blocks[1].Text != "still ok" {
			t.Fatalf("expected independent reasoning block, got %+v", draft.Blocks)
		}
	})

	t.Run("CJKStraddlingBoundarySplitsAtRuneEdge", func(t *testing.T) {
		buf := records.NewPartialOutputBuffer("req-cjk", 1)
		// Leave 5 bytes remaining in reasoning budget; "ab中cd" = 1+1+3+1+1 = 7 bytes; prefix fitting 5 bytes is "ab中" (5 bytes).
		buf.Push("reasoning", 0, strings.Repeat("r", records.MaxPartialOutputReasoningBytes-5))
		buf.Push("reasoning", 0, "ab中cd")
		// Subsequent chunk must be ignored.
		buf.Push("reasoning", 0, "x")

		draft := buf.Finalize()
		if draft == nil || !draft.Truncated {
			t.Fatalf("expected truncated draft, got %+v", draft)
		}
		got := draft.Blocks[0].Text
		if !utf8.ValidString(got) {
			t.Fatal("truncated reasoning is not valid UTF-8")
		}
		if !strings.HasSuffix(got, "ab中") {
			t.Fatalf("expected suffix %q, got suffix %q", "ab中", got[len(got)-min(len(got), 10):])
		}
		if util.SerializedInnerJSONBytes(got) != records.MaxPartialOutputReasoningBytes {
			t.Fatalf("serialized reasoning bytes = %d, want %d", util.SerializedInnerJSONBytes(got), records.MaxPartialOutputReasoningBytes)
		}
	})

	t.Run("NewBlockZeroPrefixDoesNotCreateEmptyBlock", func(t *testing.T) {
		buf := records.NewPartialOutputBuffer("req-no-empty", 1)
		buf.Push("text", 0, strings.Repeat("a", records.MaxPartialOutputTextBytes-2))
		// Opening a new text block with a 4-byte emoji when only 2 bytes remain MUST NOT emit an empty block.
		buf.Push("text", 1, "🚀")
		draft := buf.Finalize()
		if draft == nil || !draft.Truncated {
			t.Fatalf("expected truncated draft, got %+v", draft)
		}
		if len(draft.Blocks) != 1 {
			t.Fatalf("expected 1 block (no empty block), got %d: %+v", len(draft.Blocks), draft.Blocks)
		}
	})
}

func TestPartialOutputBuffer_InvalidUTF8Replacement(t *testing.T) {
	buf := records.NewPartialOutputBuffer("req-utf8", 1)
	buf.Push("text", 0, string([]byte{'o', 'k', 0xff, 0xfe, '!'}))
	buf.Push("reasoning", 1, string([]byte{0x80}))
	buf.Push("text", 2, "")

	draft := buf.Finalize()
	if draft == nil {
		t.Fatal("Finalize() = nil")
	}
	if !utf8.ValidString(draft.Text) || draft.Text != "ok\uFFFD!" {
		t.Fatalf("draft.Text = %q, want %q", draft.Text, "ok\uFFFD!")
	}
	if len(draft.Blocks) != 2 || draft.Blocks[1].Text != "\uFFFD" {
		t.Fatalf("unexpected blocks: %+v", draft.Blocks)
	}
}

func TestPartialOutputBuffer_NulByteWorstCaseJSONSize(t *testing.T) {
	buf := records.NewPartialOutputBuffer("req-nul", 1)
	// Each '\x00' encodes as 6 inner JSON bytes (`\u0000`).
	buf.Push("text", 0, strings.Repeat("\x00", 20_000))
	// Must lock text after overflow even though 4 bytes remain (65536 - 10922*6 = 4).
	buf.Push("text", 0, "a")
	buf.Push("reasoning", 1, strings.Repeat("\x00", 10_000))
	buf.Push("reasoning", 1, "b")

	draft := buf.Finalize()
	if draft == nil || !draft.Truncated {
		t.Fatalf("expected truncated draft, got %+v", draft)
	}
	wantTextNuls := records.MaxPartialOutputTextBytes / 6 // 10922
	if len(draft.Text) != wantTextNuls || draft.Text != strings.Repeat("\x00", wantTextNuls) {
		t.Fatalf("text len = %d, want %d raw NULs (strict prefix monotonicity must drop 'a')", len(draft.Text), wantTextNuls)
	}
	if got := util.SerializedInnerJSONBytes(draft.Text); got > records.MaxPartialOutputTextBytes || got != wantTextNuls*6 {
		t.Fatalf("serialized text bytes = %d, want %d", got, wantTextNuls*6)
	}
	wantReasonNuls := records.MaxPartialOutputReasoningBytes / 6 // 5461
	if len(draft.Blocks[1].Text) != wantReasonNuls {
		t.Fatalf("reasoning len = %d, want %d raw NULs", len(draft.Blocks[1].Text), wantReasonNuls)
	}
	if got := util.SerializedInnerJSONBytes(draft.Blocks[1].Text); got > records.MaxPartialOutputReasoningBytes || got != wantReasonNuls*6 {
		t.Fatalf("serialized reasoning bytes = %d, want %d", got, wantReasonNuls*6)
	}

	po := records.MaterializeTurnPartialOutput(draft, 1)
	raw, err := util.MarshalNoEscape(po)
	if err != nil {
		t.Fatalf("MarshalNoEscape: %v", err)
	}
	// Worst-case JSON MUST stay well below 512 KiB close batch cap (<= ~170 KiB).
	if len(raw) > 200_000 {
		t.Fatalf("worst-case TurnPartialOutput JSON len = %d, want <= 200000", len(raw))
	}
}

func TestPartialOutputBuffer_64BlockCap(t *testing.T) {
	buf := records.NewPartialOutputBuffer("req-blocks", 1)
	for i := range uint64(records.MaxPartialOutputBlocks) {
		kind := "text"
		if i%2 == 0 {
			kind = "reasoning"
		}
		buf.Push(kind, i, "x")
	}
	// Appending to the 64th block with the same (kind, blockIndex) still merges without truncation.
	buf.Push("text", records.MaxPartialOutputBlocks-1, "y")

	draftBeforeOverflow := buf.Finalize()
	if draftBeforeOverflow == nil || draftBeforeOverflow.Truncated {
		t.Fatalf("expected non-truncated 64-block draft, got %+v", draftBeforeOverflow)
	}
	if len(draftBeforeOverflow.Blocks) != records.MaxPartialOutputBlocks {
		t.Fatalf("len(Blocks) = %d, want %d", len(draftBeforeOverflow.Blocks), records.MaxPartialOutputBlocks)
	}
	if draftBeforeOverflow.Blocks[records.MaxPartialOutputBlocks-1].Text != "xy" {
		t.Fatalf("64th block text = %q, want %q", draftBeforeOverflow.Blocks[records.MaxPartialOutputBlocks-1].Text, "xy")
	}

	// Opening a 65th distinct block MUST be rejected and flip Truncated=true.
	buf.Push("reasoning", records.MaxPartialOutputBlocks, "overflow")
	draftAfter := buf.Finalize()
	if !draftAfter.Truncated || len(draftAfter.Blocks) != records.MaxPartialOutputBlocks {
		t.Fatalf("expected Truncated=true with 64 blocks, got truncated=%v len=%d", draftAfter.Truncated, len(draftAfter.Blocks))
	}
}

func TestPartialOutputBuffer_EmptyAndAfterMessageIndexNullMarshal(t *testing.T) {
	empty := records.NewPartialOutputBuffer("req-empty", 1)
	empty.Push("text", 0, "")
	empty.Push("tool_call", 0, "ignored-kind")
	if draft := empty.Finalize(); draft != nil {
		t.Fatalf("expected nil draft for empty buffer, got %+v", draft)
	}
	if po := records.MaterializeTurnPartialOutput(nil, 2); po != nil {
		t.Fatalf("expected nil from MaterializeTurnPartialOutput(nil, 2), got %+v", po)
	}
	if m := records.TurnPartialOutputToMap(nil); m != nil {
		t.Fatalf("expected nil from TurnPartialOutputToMap(nil), got %+v", m)
	}

	buf := records.NewPartialOutputBuffer("req-null-idx", 1)
	buf.Push("text", 0, "draft")
	poNull := records.MaterializeTurnPartialOutput(buf.Finalize(), 0)
	if poNull == nil || poNull.AfterMessageIndex != nil {
		t.Fatalf("expected AfterMessageIndex=nil for messageCount=0, got %+v", poNull)
	}
	raw, err := json.Marshal(poNull)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	if !strings.Contains(string(raw), `"afterMessageIndex":null`) {
		t.Fatalf("marshaled JSON missing explicit afterMessageIndex:null: %s", string(raw))
	}
	poMap := records.TurnPartialOutputToMap(poNull)
	if val, exists := poMap["afterMessageIndex"]; !exists || val != nil {
		t.Fatalf("TurnPartialOutputToMap afterMessageIndex = (%v, exists=%v), want (nil, true)", val, exists)
	}
}

func TestPartialOutputBuffer_ConcurrentPushRaceFree(t *testing.T) {
	buf := records.NewPartialOutputBuffer("req-race", 1)
	var wg sync.WaitGroup
	for g := range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				if g%2 == 0 {
					buf.Push("text", 0, "hello ")
				} else {
					buf.Push("reasoning", 1, "think ")
				}
			}
		}()
	}
	wg.Wait()
	draft := buf.Finalize()
	if draft == nil || len(draft.Blocks) == 0 {
		t.Fatalf("expected non-empty draft after concurrent pushes, got %+v", draft)
	}
}
