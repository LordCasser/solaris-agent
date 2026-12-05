package records

import (
	"slices"
	"strings"
	"testing"

	"github.com/LordCasser/solaris-agent/go/internal/errors"
	"github.com/LordCasser/solaris-agent/go/internal/util"
)

func uintPtr(v uint64) *uint64 { return &v }

func TestRuntimeEventCatalogAndValidation(t *testing.T) {
	if len(PersistentRuntimeEventKinds) != 9 || len(TransientRuntimeEventKinds) != 3 || len(RuntimeEventKinds) != 12 {
		t.Fatalf("unexpected runtime event catalog counts: %d/%d/%d",
			len(PersistentRuntimeEventKinds), len(TransientRuntimeEventKinds), len(RuntimeEventKinds))
	}
	for _, kind := range TransientRuntimeEventKinds {
		if _, err := ValidatePersistentRuntimeEvent(RuntimeEventSpec{Event: kind, Content: "x"}); !errors.IsCode(err, "invalid-input") {
			t.Fatalf("transient event %q should fail ValidatePersistentRuntimeEvent, got %v", kind, err)
		}
	}
	spec, err := ValidatePersistentRuntimeEvent(RuntimeEventSpec{
		Event:   EventConversationConsulted,
		Content: `{"ok":true}`,
		Meta:    map[string]any{"fromConversationId": "main"},
	})
	if err != nil || spec.Event != EventConversationConsulted {
		t.Fatalf("unexpected valid event result: %+v err=%v", spec, err)
	}
	if !IsValidMessageRole("user") || !IsValidMessageRole("assistant") || !IsValidMessageRole("tool") || !IsValidMessageRole("event") || !IsValidMessageRole("system") {
		t.Fatal("expected standard roles to be valid")
	}
	if IsValidMessageRole("developer") {
		t.Fatal("expected unknown role to be invalid")
	}
}

func TestDelegationOutcomeBoundsAndOffloadStub(t *testing.T) {
	longText := strings.Repeat("测", 2000) // 6000 bytes
	plain := BuildCompletedDelegationOutcome("reply", longText, nil)
	if plain.Output != nil || len(plain.Summary) > MaxDelegationSummaryBytes || len(plain.Summary) < MaxDelegationSummaryBytes-3 {
		t.Fatalf("unexpected plain delegation outcome: len=%d", len(plain.Summary))
	}

	bigContract := BuildCompletedDelegationOutcome("contract", "", map[string]any{"blob": strings.Repeat("a", 10_000)})
	truncMap, ok := bigContract.Output.(map[string]any)
	if !ok || truncMap["_truncated"] != true {
		t.Fatalf("expected truncated contract output, got %+v", bigContract.Output)
	}

	validHash := util.SHA256Hex([]byte("big-arg"))
	if aref, sz, ok := ParseOffloadStub(map[string]any{"artifactRef": validHash, "bytes": InlineArgumentBytes + 1}); !ok || aref != validHash || sz != InlineArgumentBytes+1 {
		t.Fatalf("expected valid offload stub, got (%q, %d, %v)", aref, sz, ok)
	}
	// Inline small business object with <= 65536 bytes MUST NOT be misclassified.
	if _, _, ok := ParseOffloadStub(map[string]any{"artifactRef": validHash, "bytes": 42}); ok {
		t.Fatal("small bytes=42 must not be classified as offload stub")
	}
	if _, _, ok := ParseOffloadStub(map[string]any{"artifactRef": validHash, "bytes": InlineArgumentBytes + 1, "extra": true}); ok {
		t.Fatal("3-key object must not be classified as offload stub")
	}
}

func TestUsageReportAndConfirmedLowerBound(t *testing.T) {
	// Empty session yields deterministic zero observed/total and nil cache rates.
	emptyReport, err := ProjectUsageFromAttempts(nil, nil, UsageQuery{}, 1)
	if err != nil {
		t.Fatalf("empty usage report failed: %v", err)
	}
	if emptyReport.Totals.Attempts != 0 || emptyReport.Totals.Tokens.Total == nil || *emptyReport.Totals.Tokens.Total != 0 ||
		emptyReport.Totals.Cache.HitRate != nil || emptyReport.Totals.Cache.AttemptCoverage != nil ||
		emptyReport.Totals.Cache.NonReadInputTokens == nil || *emptyReport.Totals.Cache.NonReadInputTokens != 0 {
		t.Fatalf("unexpected empty usage totals: %+v", emptyReport.Totals)
	}

	// Mixed attempts: legacy bare key + suffixed key deduplication, partial finalFields, cache coverage, Unicode sort.
	attempts := []*AttemptMeta{
		{
			Key: "attempt:r1", RequestRef: "r1", Number: 1, Status: "pending",
			Model: "prov/b-model", Purpose: "turn", ConversationID: "main", TurnID: "t1",
		},
		{
			Key: "attempt:r1:1", RequestRef: "r1", Number: 1, Status: "succeeded",
			Model: "prov/b-model", Purpose: "turn", ConversationID: "main", TurnID: "t1",
			HasUsage:    true,
			Usage:       UsageSnapshot{Input: uintPtr(100), Output: uintPtr(20), CacheRead: uintPtr(90)},
			FinalFields: []string{"input", "output", "cacheRead"},
		},
		{
			Key: "attempt:r2:1", RequestRef: "r2", Number: 1, Status: "succeeded",
			Model: "prov/a-model", Purpose: "compaction", ConversationID: "child", TurnID: "t2",
			HasUsage:    true,
			Usage:       UsageSnapshot{Input: uintPtr(900), Output: uintPtr(50)},
			FinalFields: []string{"input", "output"},
		},
		{
			// Unconfirmed streaming input (1200) must NOT count in ConfirmedSessionTokensLowerBound.
			Key: "attempt:r3:1", RequestRef: "r3", Number: 1, Status: "failed",
			Model: "prov/a-model", Purpose: "turn", ConversationID: "child", TurnID: "t3",
			HasUsage: true,
			Usage:    UsageSnapshot{Input: uintPtr(1200)},
		},
	}

	report, err := ProjectUsageFromAttempts(attempts, nil, UsageQuery{}, 10)
	if err != nil {
		t.Fatalf("ProjectUsageFromAttempts failed: %v", err)
	}
	if report.Totals.Attempts != 3 || report.Totals.IncompleteAttempts != 1 || report.Totals.Tokens.Total != nil {
		t.Fatalf("unexpected totals: %+v", report.Totals)
	}
	if report.Totals.Cache.EligibleAttempts != 1 || report.Totals.Cache.EligibleInputTokens != 100 || report.Totals.Cache.HitTokens != 90 {
		t.Fatalf("unexpected cache totals: %+v", report.Totals.Cache)
	}
	if report.Totals.Cache.HitRate == nil || *report.Totals.Cache.HitRate != 0.9 {
		t.Fatalf("expected hitRate=0.9, got %v", report.Totals.Cache.HitRate)
	}
	if len(report.ByModel) != 2 || report.ByModel[0].Model != "prov/a-model" || report.ByModel[1].Model != "prov/b-model" {
		t.Fatalf("unexpected ByModel order: %+v", report.ByModel)
	}

	// ConfirmedSessionTokensLowerBound = (100+20) + (900+50) + 0 = 1070 (ignores unconfirmed 1200).
	lb, err := ConfirmedSessionTokensLowerBound(attempts, nil)
	if err != nil || lb != 1070 {
		t.Fatalf("expected ConfirmedSessionTokensLowerBound=1070, got (%d, %v)", lb, err)
	}

	// Conflicting settled legacy vs suffixed attempt forms -> 503 corrupt-session.
	conflicting := []*AttemptMeta{
		{
			Key: "attempt:rc", RequestRef: "rc", Number: 1, Status: "succeeded",
			Model: "p/m", Purpose: "turn", Usage: UsageSnapshot{Input: uintPtr(10)}, FinalFields: []string{"input"},
		},
		{
			Key: "attempt:rc:1", RequestRef: "rc", Number: 1, Status: "succeeded",
			Model: "p/m", Purpose: "turn", Usage: UsageSnapshot{Input: uintPtr(20)}, FinalFields: []string{"input"},
		},
	}
	if _, err := UniqueAttemptForms(conflicting); !errors.IsCode(err, "corrupt-session") {
		t.Fatalf("expected corrupt-session for conflicting forms, got %v", err)
	}

	// Usage overflow -> 503 usage-overflow.
	overflowing := []*AttemptMeta{
		{
			Key: "attempt:o1:1", RequestRef: "o1", Number: 1, Status: "succeeded",
			Model: "p/m", Purpose: "turn", Usage: UsageSnapshot{Input: uintPtr(util.MaxSafeInt)}, FinalFields: []string{"input"},
		},
		{
			Key: "attempt:o2:1", RequestRef: "o2", Number: 1, Status: "succeeded",
			Model: "p/m", Purpose: "turn", Usage: UsageSnapshot{Input: uintPtr(1)}, FinalFields: []string{"input"},
		},
	}
	if _, err := ConfirmedSessionTokensLowerBound(overflowing, nil); !errors.IsCode(err, "usage-overflow") {
		t.Fatalf("expected usage-overflow, got %v", err)
	}
}

func TestTimelineVisibilityAndSubtreeClose(t *testing.T) {
	recs := map[string]any{
		"node:n1":   map[string]any{"nodeId": "n1", "parent": nil, "seq": 1, "depth": 1},
		"node:n2":   map[string]any{"nodeId": "n2", "parent": "n1", "seq": 2, "depth": 2},
		"node:n3":   map[string]any{"nodeId": "n3", "parent": "n2", "seq": 3, "depth": 3},
		"node:n4":   map[string]any{"nodeId": "n4", "parent": "n3", "seq": 4, "depth": 4},
		"node:n5":   map[string]any{"nodeId": "n5", "parent": "n3", "seq": 6, "depth": 4, "kind": "rewind"},
		"branch:b1": map[string]any{"branchId": "b1", "head": "n4", "baseHead": "n1", "createdSeq": 1, "frozen": true},
		"branch:b2": map[string]any{"branchId": "b2", "head": "n5", "baseHead": "n3", "createdSeq": 5},
		"point:p1":  map[string]any{"pointId": "p1", "nodeId": "n1", "kind": "conversation-start"},
		"point:p2":  map[string]any{"pointId": "p2", "nodeId": "n3", "kind": "conversation-turn"},
		"current":   map[string]any{"branchId": "b2", "head": "n5"},
	}
	idx, err := CheckedTimeline(recs)
	if err != nil {
		t.Fatalf("CheckedTimeline failed: %v", err)
	}
	vis, err := Visible(idx, "", "")
	if err != nil || vis == nil {
		t.Fatalf("Visible failed: %v", err)
	}
	if !slices.Equal(vis.Nodes, []string{"n1", "n2", "n3", "n5"}) {
		t.Fatalf("unexpected visible nodes: %v", vis.Nodes)
	}
	if _, hasA4 := vis.Seqs[4]; hasA4 {
		t.Fatal("seq 4 (A4) must be excluded from branch b2 seq set")
	}

	// Subtree close barrier & descendant check.
	closeRecs := map[string]any{
		"conversation:main":   map[string]any{"conversationId": "main", "parentId": nil},
		"conversation:worker": map[string]any{"conversationId": "worker", "parentId": "main"},
		"conversation:sub":    map[string]any{"conversationId": "sub", "parentId": "worker"},
		"subtree-close:worker": map[string]any{
			"targetConversationId": "worker",
			"status":               "closing",
			"startedAt":            "2026-01-01T00:00:00.000Z",
		},
	}
	if IsUnderActiveSubtreeClose(closeRecs, "main") || !IsUnderActiveSubtreeClose(closeRecs, "worker") || !IsUnderActiveSubtreeClose(closeRecs, "sub") {
		t.Fatal("unexpected IsUnderActiveSubtreeClose results")
	}

	// ContentBlock strict reasoningFormat check.
	if err := ValidateContentBlock(ContentBlock{Type: "reasoning", ReasoningFormat: "summary", EncryptedContent: "abc"}); err != nil {
		t.Fatalf("valid reasoning block rejected: %v", err)
	}
	if err := ValidateContentBlock(ContentBlock{Type: "reasoning", ReasoningFormat: "invalid"}); !errors.IsCode(err, "invalid-content-block") {
		t.Fatalf("expected invalid-content-block, got %v", err)
	}
}
