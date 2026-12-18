package solarisagent_test

import (
	"context"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"

	solarisagent "github.com/LordCasser/solaris-agent/go/v2"
	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	rtcontext "github.com/LordCasser/solaris-agent/go/v2/internal/runtime/context"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/prompts"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

func intPtrV2(v int) *int { return &v }

// ============================================================================
// 1. Golden Vectors: 64-bit Integer BM25F IDF, Pure-Rune Tokenizer & Ranking
// ============================================================================

func TestV200_GoldenVectors_IntegerBM25FIDFAndTokenizer(t *testing.T) {
	// Cross-language bit-exact golden IDF table:
	// BM25F IDF = lnScaled1e4(2*N + 2, 2*df + 1)
	goldenIDF := []struct {
		n    int64
		df   int64
		want int64
	}{
		{1, 1, 2873},
		{2, 1, 6931},
		{5, 1, 13862},
		{10, 2, 14811},
		{42, 1, 33555},
		{42, 20, 7404},
		{100, 1, 42094},
	}
	for _, tc := range goldenIDF {
		got := rtcontext.BM25FIDFScaled1e4(tc.n, tc.df)
		if got != tc.want {
			t.Errorf("BM25FIDFScaled1e4(N=%d, df=%d) = %d, want %d", tc.n, tc.df, got, tc.want)
		}
	}

	// Edge cases of LnScaled1e4: num <= den -> 0; large numerator (> 1<<48) avoids overflow via bits.Div64.
	if got := rtcontext.LnScaled1e4(5, 5); got != 0 {
		t.Fatalf("LnScaled1e4(5, 5) = %d, want 0", got)
	}
	if got := rtcontext.LnScaled1e4(10, 0); got != 0 {
		t.Fatalf("LnScaled1e4(10, 0) = %d, want 0", got)
	}
	if got := rtcontext.LnScaled1e4(int64(1)<<52, int64(1)<<51); got != 6931 {
		t.Fatalf("LnScaled1e4(2^52, 2^51) = %d, want 6931", got)
	}

	// Single-char CJK emits unigram weight 1000.
	singleCJK := rtcontext.TokenizeRecallText("锁")
	if len(singleCJK) != 1 || singleCJK[0].Term != "锁" || singleCJK[0].Weight != 1000 || singleCJK[0].ByteOffset != 0 {
		t.Fatalf("single CJK tokenization mismatch: %+v", singleCJK)
	}

	// Multi-char CJK run emits 2-grams (weight 1000) AND unigrams (weight 350) with exact UTF-8 byte offsets.
	multiCJK := rtcontext.TokenizeRecallText("死锁查")
	wantTerms := map[string]struct {
		weight int64
		offset int
	}{
		"死锁": {1000, 0},
		"锁查": {1000, 3},
		"死":  {350, 0},
		"锁":  {350, 3},
		"查":  {350, 6},
	}
	if len(multiCJK) != len(wantTerms) {
		t.Fatalf("multi CJK token count = %d (%+v), want %d", len(multiCJK), multiCJK, len(wantTerms))
	}
	for _, tok := range multiCJK {
		w, ok := wantTerms[tok.Term]
		if !ok || tok.Weight != w.weight || tok.ByteOffset != w.offset {
			t.Fatalf("unexpected CJK token %+v (want %+v)", tok, w)
		}
	}

	// ASCII identifier splitting on '_' and camelCase/digit boundaries with ASCII-only lowercase.
	idToks := rtcontext.TokenizeRecallText("parseHTTP2Response_v3")
	seenTerms := make(map[string]int)
	for _, tok := range idToks {
		seenTerms[tok.Term] = tok.ByteOffset
	}
	for _, required := range []string{"parsehttp2response_v3", "parse", "http", "2", "response", "v", "3"} {
		if _, ok := seenTerms[required]; !ok {
			t.Fatalf("missing expected split token %q in %+v", required, idToks)
		}
	}

	// 4-field weight hierarchy: user(30) > sig(22) > assistant(18) > tool(10), plus anti-echo skip.
	// Every compared unit contains all 4 fields with identical field lengths so avgFieldLen is symmetric
	// across fields, isolating pure field-weight priority (user > sig > assistant > tool).
	rawMsgs := []map[string]any{
		// u_1: matches "quasar" ONLY in tool (field 3)
		{"index": uint64(0), "role": "user", "content": "filleralpha"},
		{"index": uint64(1), "role": "assistant", "content": "fillerbeta", "toolCalls": []any{
			map[string]any{"id": "c1", "callRef": "r1", "name": "fillergamma", "arguments": `{}`},
		}},
		{"index": uint64(2), "role": "tool", "name": "fillergamma", "callId": "c1", "callRef": "r1", "content": "quasar"},
		// u_2: matches "quasar" ONLY in assistant (field 2)
		{"index": uint64(3), "role": "user", "content": "filleralpha"},
		{"index": uint64(4), "role": "assistant", "content": "quasar", "toolCalls": []any{
			map[string]any{"id": "c2", "callRef": "r2", "name": "fillergamma", "arguments": `{}`},
		}},
		{"index": uint64(5), "role": "tool", "name": "fillergamma", "callId": "c2", "callRef": "r2", "content": "fillerdelta"},
		// u_3: matches "quasar" ONLY in sig (field 1, tool name; paired tool receipt not double-ingested)
		{"index": uint64(6), "role": "user", "content": "filleralpha"},
		{"index": uint64(7), "role": "assistant", "content": "fillerbeta", "toolCalls": []any{
			map[string]any{"id": "c3", "callRef": "r3", "name": "quasar", "arguments": `{}`},
		}},
		{"index": uint64(8), "role": "tool", "name": "quasar", "callId": "c3", "callRef": "r3", "content": "fillerdelta"},
		// u_4: matches "quasar" ONLY in user (field 0)
		{"index": uint64(9), "role": "user", "content": "quasar"},
		{"index": uint64(10), "role": "assistant", "content": "fillerbeta", "toolCalls": []any{
			map[string]any{"id": "c4", "callRef": "r4", "name": "fillergamma", "arguments": `{}`},
		}},
		{"index": uint64(11), "role": "tool", "name": "fillergamma", "callId": "c4", "callRef": "r4", "content": "fillerdelta"},
		// u_5: Pure echo unit (empty assistant content + recall_context only) MUST be excluded from Search corpus!
		{"index": uint64(12), "role": "assistant", "content": "", "toolCalls": []any{
			map[string]any{"id": "c_echo", "callRef": "r_echo", "name": "recall_context", "arguments": `{"query":"quasar"}`},
		}},
		{"index": uint64(13), "role": "tool", "name": "recall_context", "callId": "c_echo", "callRef": "r_echo", "content": `{"hits":["quasar"]}`},
		// u_6: Mixed batch: recall_context stripped, business tool kept!
		{"index": uint64(14), "role": "assistant", "content": "", "toolCalls": []any{
			map[string]any{"id": "c_mix_echo", "callRef": "r_mix_echo", "name": "recall_context", "arguments": `{"query":"echoonlytoken"}`},
			map[string]any{"id": "c_mix_real", "callRef": "r_mix_real", "name": "real_tool", "arguments": `{"k":"mixedrealtoken"}`},
		}},
		{"index": uint64(15), "role": "tool", "name": "recall_context", "callId": "c_mix_echo", "callRef": "r_mix_echo", "content": "echoonlytoken"},
		{"index": uint64(16), "role": "tool", "name": "real_tool", "callId": "c_mix_real", "callRef": "r_mix_real", "content": "mixedrealtoken"},
	}
	indexed := make([]rtcontext.IndexedMessage, len(rawMsgs))
	for i, m := range rawMsgs {
		indexed[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: m}
	}
	compView := &records.CompactionViewRecord{
		ViewID:                 "cv_rank",
		ConversationID:         "main",
		CoveredThroughSeq:      18,
		CoveredThroughMsgIndex: 16,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				SummaryID:     "c_1",
				StartUnitID:   "u_1",
				EndUnitID:     "u_6",
				StartMsgIndex: 0,
				EndMsgIndex:   16,
				Summary:       "compacted ranking corpus",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 2},   // tool
					{UnitID: "u_2", StartMsgIndex: 3, EndMsgIndex: 5},   // assistant
					{UnitID: "u_3", StartMsgIndex: 6, EndMsgIndex: 8},   // sig
					{UnitID: "u_4", StartMsgIndex: 9, EndMsgIndex: 11},  // user
					{UnitID: "u_5", StartMsgIndex: 12, EndMsgIndex: 13}, // pure echo -> MUST be skipped
					{UnitID: "u_6", StartMsgIndex: 14, EndMsgIndex: 16}, // mixed batch
				},
			},
		},
	}
	env := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    rawMsgs,
		Indexed:        indexed,
		CompactionView: compView,
		BudgetBytes:    definitions.DefaultRecallMaxPageBytes,
	}

	res, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "quasar"})
	if err != nil {
		t.Fatalf("ExecuteRecall(quasar): %v", err)
	}
	hits, _ := res["hits"].([]map[string]any)
	gotOrder := make([]string, len(hits))
	for i, h := range hits {
		gotOrder[i], _ = h["unitId"].(string)
	}
	// Expected strict field-weight ordering: u_4(user) > u_3(sig) > u_2(assistant) > u_1(tool), and u_5(echo) absent!
	wantOrder := []string{"u_4", "u_3", "u_2", "u_1"}
	if !slices.Equal(gotOrder, wantOrder) {
		t.Fatalf("BM25F field ranking order = %v, want %v (hits=%#v)", gotOrder, wantOrder, hits)
	}

	// Echo-only token inside mixed batch u_6 MUST NOT match, while real_tool token inside u_6 MUST match!
	echoRes, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "echoonlytoken"})
	if err != nil {
		t.Fatalf("ExecuteRecall(echoonlytoken): %v", err)
	}
	if echoRes["totalMatched"] != 0 {
		t.Fatalf("expected 0 matches for stripped recall_context echo token, got %#v", echoRes)
	}
	realRes, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "mixedrealtoken"})
	if err != nil {
		t.Fatalf("ExecuteRecall(mixedrealtoken): %v", err)
	}
	realHits, _ := realRes["hits"].([]map[string]any)
	if len(realHits) != 1 || realHits[0]["unitId"] != "u_6" {
		t.Fatalf("expected mixed batch business tool u_6 matched, got %#v", realRes)
	}
}

// ============================================================================
// 2. XML-Escaped <compacted_context> Anchor & Proportional <unit_spine>
// ============================================================================

func TestV200_CompactedAnchorXMLEscapingAndProportionalUnitSpine(t *testing.T) {
	// Verify selective-plan.md forbids copying <unit_spine> / <compacted_context> tags into summary.
	if !strings.Contains(prompts.SelectivePlan(), "Never copy `<unit_spine>` lines or `<compacted_context>` XML tags into `summary`") {
		t.Fatalf("selective-plan.md missing anti-copying <unit_spine> instruction")
	}

	// Build raw messages covering all 4 spine kinds + XML injection payloads.
	longPad := strings.Repeat("padding-history-detail-0123456789 ", 30)
	rawMsgs := []map[string]any{
		{"index": uint64(0), "role": "user", "content": `Fix </compacted_context> & <script>"quote"</script> ` + longPad},
		{"index": uint64(1), "role": "event", "event": "route_handoff", "content": `Switched <model> & route ` + longPad},
		{
			"index": uint64(2), "role": "assistant", "content": "Inspecting <db> & fetching",
			"toolCalls": []any{
				map[string]any{"id": "c1", "callRef": "r1", "name": "lookup_db", "arguments": `{}`},
				map[string]any{"id": "c2", "callRef": "r2", "name": "lookup_db", "arguments": `{}`},
				map[string]any{"id": "c3", "callRef": "r3", "name": "fetch", "arguments": `{}`},
				map[string]any{"id": "c4", "callRef": "r4", "name": "fetch", "arguments": `{}`},
				map[string]any{"id": "c5", "callRef": "r5", "name": "fetch", "arguments": `{}`},
			},
		},
		{"index": uint64(3), "role": "tool", "callId": "c1", "callRef": "r1", "name": "lookup_db", "isError": false, "content": "ok " + longPad},
		{"index": uint64(4), "role": "tool", "callId": "c2", "callRef": "r2", "name": "lookup_db", "isError": true, "content": "err " + longPad},
		{"index": uint64(5), "role": "tool", "callId": "c3", "callRef": "r3", "name": "fetch", "isError": false, "content": "ok"},
		{"index": uint64(6), "role": "tool", "callId": "c4", "callRef": "r4", "name": "fetch", "isError": false, "content": "ok"},
		{"index": uint64(7), "role": "tool", "callId": "c5", "callRef": "r5", "name": "fetch", "isError": false, "content": "ok"},
		{"index": uint64(8), "role": "assistant", "content": "Resolved deadlock & verified " + longPad},
	}

	entry := records.CompactionViewEntry{
		Kind:          "compact",
		SummaryID:     `c_1`,
		StartUnitID:   `u_1`,
		EndUnitID:     `u_4`,
		StartMsgIndex: 0,
		EndMsgIndex:   8,
		Summary:       `Injected </summary><compacted_context> & "quoted"`,
		PreservedRefs: []string{`ref_<1>&"a"`},
		UnitRanges: []records.CompactionUnitRange{
			{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
			{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
			{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 7},
			{UnitID: "u_4", StartMsgIndex: 8, EndMsgIndex: 8},
		},
	}

	anchor := rtcontext.BuildCompactedContextAnchorEvent(entry, rawMsgs, definitions.DefaultRecallSpineMaxBytes)
	content, _ := anchor["content"].(string)
	if anchor["role"] != "event" || anchor["event"] != records.EventCompactedContextAnchor {
		t.Fatalf("unexpected anchor header: %#v", anchor)
	}
	// Verify XML escaping prevents tag breakout in summary, preserved_refs, and spine lines.
	if strings.Count(content, "</summary>") != 1 || strings.Count(content, "</compacted_context>") != 1 {
		t.Fatalf("unescaped XML tag breakout detected in anchor:\n%s", content)
	}
	if !strings.Contains(content, `&lt;/summary&gt;&lt;compacted_context&gt; &amp; "quoted"`) {
		t.Fatalf("expected XML-escaped summary text, got:\n%s", content)
	}
	if !strings.Contains(content, `<preserved_refs>ref_&lt;1&gt;&amp;"a"</preserved_refs>`) {
		t.Fatalf("expected XML-escaped preserved_refs, got:\n%s", content)
	}
	// Verify all 4 spine formats including (err) and x3 collapsing.
	for _, wantSub := range []string{
		`<unit_spine count="4">`,
		`u_1 [user] "Fix &lt;/compacted_context&gt; &amp; &lt;script&gt;`,
		`u_2 [event:route_handoff] "Switched &lt;model&gt; &amp; route`,
		`u_3 [tools: lookup_db, lookup_db(err), fetchx3] "Inspecting &lt;db&gt; &amp; fetching"`,
		`u_4 [assistant] "Resolved deadlock &amp; verified`,
		`</unit_spine>`,
	} {
		if !strings.Contains(content, wantSub) {
			t.Fatalf("anchor missing expected spine substring %q:\n%s", wantSub, content)
		}
	}

	// spineMaxBytes == 0 strictly disables <unit_spine>.
	noSpine := rtcontext.BuildCompactedContextAnchorEvent(entry, rawMsgs, 0)
	if strings.Contains(noSpine["content"].(string), "<unit_spine") {
		t.Fatalf("spineMaxBytes=0 MUST omit <unit_spine>, got:\n%s", noSpine["content"])
	}

	// Proportional 30% net-savings cap omits <unit_spine> on small span so compaction validator passes cleanly.
	smallRaw := []map[string]any{
		{"index": uint64(0), "role": "user", "content": strings.Repeat("short-span-payload ", 25)},
		{"index": uint64(1), "role": "assistant", "content": "done"},
	}
	smallIndexed := []rtcontext.IndexedMessage{
		{Index: 0, CommitSeq: 2, Message: smallRaw[0]},
		{Index: 1, CommitSeq: 3, Message: smallRaw[1]},
	}
	smallUnits := rtcontext.PartitionContextUnits(smallIndexed)
	smallPlan := map[string]any{
		"spans": []any{
			map[string]any{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Short summary.", "preservedRefs": nil},
		},
	}
	matSmall, err := rtcontext.MaterializeCompactionPlanWithContext(smallPlan, smallUnits, rtcontext.CompactionMaterializeOptions{
		ConversationID: "main",
		BranchID:       "b1",
		RawMessages:    smallRaw,
	})
	if err != nil {
		t.Fatalf("proportional cap should prevent small span from hitting no-net-token-reduction: %v", err)
	}
	if matSmall.AfterTokens >= matSmall.BeforeTokens {
		t.Fatalf("expected AfterTokens (%d) < BeforeTokens (%d)", matSmall.AfterTokens, matSmall.BeforeTokens)
	}

	// Huge 40-unit span under spineMaxBytes=768 triggers greedy 40% head / 60% tail omission sampling.
	manyRaw := make([]map[string]any, 40)
	manyRanges := make([]records.CompactionUnitRange, 40)
	for i := range 40 {
		manyRaw[i] = map[string]any{
			"index":   uint64(i),
			"role":    "user",
			"content": fmt.Sprintf("Step %02d verbose work log: %s", i+1, strings.Repeat("alpha-beta-gamma ", 12)),
		}
		manyRanges[i] = records.CompactionUnitRange{
			UnitID:        fmt.Sprintf("u_%d", i+1),
			StartMsgIndex: uint64(i),
			EndMsgIndex:   uint64(i),
		}
	}
	manyEntry := records.CompactionViewEntry{
		Kind:          "compact",
		SummaryID:     "c_big",
		StartUnitID:   "u_1",
		EndUnitID:     "u_40",
		StartMsgIndex: 0,
		EndMsgIndex:   39,
		Summary:       "Compact 40 steps.",
		UnitRanges:    manyRanges,
	}
	sampledAnchor := rtcontext.BuildCompactedContextAnchorEvent(manyEntry, manyRaw, 768)
	sampledText := sampledAnchor["content"].(string)
	if !strings.Contains(sampledText, `<unit_spine count="40">`) ||
		!strings.Contains(sampledText, "units omitted; use recall_context({ query }) to search") ||
		!strings.Contains(sampledText, "u_1 [user]") ||
		!strings.Contains(sampledText, "u_40 [user]") {
		t.Fatalf("expected head/tail sampled <unit_spine> with omission line:\n%s", sampledText)
	}
	sStart := strings.Index(sampledText, "<unit_spine ")
	sEnd := strings.Index(sampledText, "</unit_spine>") + len("</unit_spine>")
	if sEnd-sStart > 768 {
		t.Fatalf("sampled <unit_spine> exceeded spineMaxBytes=768: got %d bytes", sEnd-sStart)
	}
}

// ============================================================================
// 3. Schema v8, implementationHash v8, RecallConfig Validation & Budget Formula
// ============================================================================

func TestV200_SchemaV8_ImplHashV8_And_RecallConfigValidation(t *testing.T) {
	ctx := t.Context()

	// 1. Profile.Context.Recall bounds validation (400 invalid-profile outside [2048,65536] / [0,8192]).
	for _, tc := range []struct {
		name    string
		page    *int
		spine   *int
		wantErr bool
	}{
		{"min_bounds", intPtrV2(2_048), intPtrV2(0), false},
		{"max_bounds", intPtrV2(65_536), intPtrV2(8_192), false},
		{"page_too_small", intPtrV2(2_047), nil, true},
		{"page_too_large", intPtrV2(65_537), nil, true},
		{"spine_negative", nil, intPtrV2(-1), true},
		{"spine_too_large", nil, intPtrV2(8_193), true},
	} {
		_, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
			ID:           "p-" + tc.name,
			Instructions: "test",
			Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
			Context: &solarisagent.ContextOptions{
				Recall: &solarisagent.RecallConfig{
					MaxPageBytes:  tc.page,
					SpineMaxBytes: tc.spine,
				},
			},
		})
		if tc.wantErr && !errors.IsCode(err, "invalid-profile") {
			t.Errorf("%s: expected 400 invalid-profile, got %v", tc.name, err)
		}
		if !tc.wantErr && err != nil {
			t.Errorf("%s: unexpected error: %v", tc.name, err)
		}
	}

	// 2. implementationHash v8: Recall config excluded from hash, included in CanonicalSurfaceDescriptor;
	//    Delegation.MaxOpenChildren changes hash (encoded under "maxOpenChildren").
	prov := map[string]any{
		"id":      "p",
		"type":    "chat-completions",
		"baseUrl": "https://example.invalid/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "KEY"},
		"models":  []any{map[string]any{"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4_096}},
	}
	makeSnap := func(page, spine int, maxOpen uint32) *surface.HostSurfaceSnapshot {
		t.Helper()
		prof, err := definitions.DefineProfile(definitions.ProfileOptions{
			ID:           "main",
			Instructions: "sys",
			Models:       definitions.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
			Context: &definitions.ContextOptions{
				Recall: &definitions.RecallConfig{
					MaxPageBytes:  intPtrV2(page),
					SpineMaxBytes: intPtrV2(spine),
				},
			},
			Delegation: &definitions.DelegationOptions{
				MaxOpenChildren: maxOpen,
			},
		})
		if err != nil {
			t.Fatalf("DefineProfile: %v", err)
		}
		snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
			Providers: []map[string]any{prov},
			Profiles:  []*definitions.ProfileDefinition{prof},
		})
		if err != nil {
			t.Fatalf("BuildSurfaceSnapshot: %v", err)
		}
		return snap
	}

	seed := surface.ActiveBranchSeeds{RootProfileID: "main", SeedProfileIDs: []string{"main"}, BoundModelKeys: []string{"p/m1"}}
	snapA := makeSnap(16_384, 2_048, 3)
	snapB := makeSnap(32_768, 0, 3) // Only recall config changed!
	snapC := makeSnap(16_384, 2_048, 5)

	infoA, err := surface.ComputeImplementationHash(snapA, seed)
	if err != nil {
		t.Fatalf("ComputeImplementationHash A: %v", err)
	}
	infoB, err := surface.ComputeImplementationHash(snapB, seed)
	if err != nil {
		t.Fatalf("ComputeImplementationHash B: %v", err)
	}
	infoC, err := surface.ComputeImplementationHash(snapC, seed)
	if err != nil {
		t.Fatalf("ComputeImplementationHash C: %v", err)
	}
	if infoA.Version != 8 {
		t.Fatalf("implementationHash version = %d, want 8", infoA.Version)
	}
	if infoA.Hash != infoB.Hash {
		t.Fatalf("changing Profile.Context.Recall MUST NOT drift implementationHash v8: %s != %s", infoA.Hash, infoB.Hash)
	}
	if infoA.Hash == infoC.Hash {
		t.Fatalf("changing Delegation.MaxOpenChildren MUST drift implementationHash v8")
	}
	if slices.Equal(snapA.CanonicalDescriptor, snapB.CanonicalDescriptor) {
		t.Fatalf("changing Profile.Context.Recall MUST change CanonicalSurfaceDescriptor")
	}

	// 3. Batch-aware ComputeEffectiveRecallBudget formula checks.
	if got := rtcontext.ComputeEffectiveRecallBudget(rtcontext.RecallBudgetInput{
		ConfiguredMaxPageBytes: 16_384,
		EffectiveToolLimit:     32_000,
		BatchSize:              4,
		RecallBatchCount:       4,
		RemainingInputTokens:   16_000, // windowShare = 16000*3/(4*4) = 3000
	}); got != 3_000 {
		t.Fatalf("batch budget = %d, want 3000", got)
	}
	if got := rtcontext.ComputeEffectiveRecallBudget(rtcontext.RecallBudgetInput{
		ConfiguredMaxPageBytes: 16_384,
		EffectiveToolLimit:     32_000,
		BatchSize:              1,
		RecallBatchCount:       1,
		RemainingInputTokens:   0, // clamps to floorBytes = 2048
	}); got != 2_048 {
		t.Fatalf("exhausted budget = %d, want 2048", got)
	}
	if got := rtcontext.ComputeEffectiveRecallBudget(rtcontext.RecallBudgetInput{
		ConfiguredMaxPageBytes: 16_384,
		EffectiveToolLimit:     32_000,
		BatchSize:              256, // batchCapPerCall = 393216/256 = 1536 < 2048
		RecallBatchCount:       1,
		RemainingInputTokens:   0,
	}); got != 1_536 {
		t.Fatalf("huge batch budget = %d, want 1536", got)
	}

	// 4. Schema v7 journal on disk rejected with 409 session-schema-unsupported { found: 7, supported: 8 }.
	dataDir := filepath.Join(t.TempDir(), "v7-reject")
	sessDir := filepath.Join(dataDir, "sessions", "legacy-v7")
	if err := os.MkdirAll(sessDir, 0o700); err != nil {
		t.Fatalf("MkdirAll: %v", err)
	}
	v7Line := `{"version":1,"seq":1,"changes":[{"id":"session:meta","value":{"schemaVersion":7,"sessionId":"legacy-v7","rootProfileId":"main","rootConversationId":"main","foregroundConversationId":"main","createdAt":"2026-01-01T00:00:00.000Z","updatedAt":"2026-01-01T00:00:00.000Z"}}]}` + "\n"
	if err := os.WriteFile(filepath.Join(sessDir, "journal.jsonl"), []byte(v7Line), 0o600); err != nil {
		t.Fatalf("WriteFile v7: %v", err)
	}
	prof, _ := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "sys",
		Models:       solarisagent.ProfileModelsOptions{Default: "p/m1", Allowed: []string{"p/m1"}},
	})
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           dataDir,
		Providers:         []map[string]any{prov},
		Profiles:          []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID:  "main",
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()
	_, openErr := srv.OpenSession(ctx, "legacy-v7", solarisagent.OpenSessionOptions{})
	se, ok := solarisagent.AsServiceError(openErr)
	if !ok || se.Code != "session-schema-unsupported" || se.Status != 409 || se.Details["supported"] != solarisagent.SessionSchemaVersion {
		t.Fatalf("expected 409 session-schema-unsupported { supported: %d }, got %v (details=%#v)", solarisagent.SessionSchemaVersion, openErr, se.Details)
	}
}

// ============================================================================
// 4. Layer 4a <recall_context> Co-Sourced Guidance & Prefix KV Cache Invariance
// ============================================================================

func TestV200_Layer4aRecallGuidanceAndPrefixKVCacheInvariance(t *testing.T) {
	ctx := t.Context()

	var (
		mu       sync.Mutex
		captured []solarisagent.ModelRequest
	)
	proto := &v140FuncProto{
		fn: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			mu.Lock()
			captured = append(captured, req)
			mu.Unlock()
			last := ""
			if len(req.Messages) > 0 {
				last, _ = req.Messages[len(req.Messages)-1]["content"].(string)
			}
			if req.ResponseFormat != nil && req.ResponseFormat["type"] == "json_schema" {
				return v140TextStream(v140CompactionPlanJSON(last), 20, 10), nil
			}
			return v140TextStream("ack", 10, 5), nil
		},
	}

	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Base assistant instructions.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/m1", Allowed: []string{"mock/m1"}},
		Context:      &solarisagent.ContextOptions{Compaction: &solarisagent.CompactionOptions{}},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	provL4a := map[string]any{
		"id":      "mock",
		"type":    "chat-completions",
		"baseUrl": "https://mock.invalid/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "KEY"},
		"models":  []any{map[string]any{"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4_096}},
	}
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           filepath.Join(t.TempDir(), "layer4a"),
		Providers:         []map[string]any{provL4a},
		Profiles:          []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID:  "main",
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
		Protocol:          proto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-l4a"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	fg, _ := sess.Conversations().Foreground()

	// Turn 1 (pre-compaction): NO recall_context tool, NO <recall_context> Layer 4a guidance.
	if _, err := fg.Submit(ctx, "Initial verbose message "+strings.Repeat("word ", 200)); err != nil {
		t.Fatalf("Submit 1: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle 1: %v", err)
	}

	// Compact u_1..u_2 -> c_1.
	cr, err := fg.Compact(ctx, solarisagent.CompactOptions{})
	if err != nil || !cr.Compacted {
		t.Fatalf("Compact: res=%+v err=%v", cr, err)
	}

	// Turn 2 & Turn 3 (post-compaction): BOTH carry recall_context tool + <recall_context> guidance + byte-identical System!
	for _, prompt := range []string{"Post-compact turn 2", "Post-compact turn 3"} {
		if _, err := fg.Submit(ctx, prompt); err != nil {
			t.Fatalf("Submit %q: %v", prompt, err)
		}
		if err := fg.WhenIdle(ctx); err != nil {
			t.Fatalf("WhenIdle %q: %v", prompt, err)
		}
	}

	// Sideband with ToolsMode == disabled MUST omit recall_context tool AND <recall_context> Layer 4a guidance.
	if _, err := fg.Sideband(ctx, solarisagent.SidebandOptions{
		Prompt:    "Sideband disabled tools check",
		ToolsMode: solarisagent.SidebandToolsDisabled,
	}); err != nil {
		t.Fatalf("Sideband(disabled): %v", err)
	}

	mu.Lock()
	reqs := slices.Clone(captured)
	mu.Unlock()
	if len(reqs) != 5 { // Turn1, Compact, Turn2, Turn3, Sideband(disabled)
		t.Fatalf("expected 5 model requests, got %d", len(reqs))
	}

	hasRecallTool := func(r solarisagent.ModelRequest) bool {
		for _, td := range r.Tools {
			if td.Name == "recall_context" {
				return true
			}
		}
		return false
	}

	// Turn 1 (reqs[0]): no recall tool, no <recall_context>.
	if hasRecallTool(reqs[0]) || strings.Contains(reqs[0].System, "<recall_context>") {
		t.Fatalf("pre-compaction Turn 1 must omit recall_context tool and Layer 4a guidance")
	}
	// Turn 2 (reqs[2]) & Turn 3 (reqs[3]): both have recall_context tool, <recall_context> guidance, and byte-identical System!
	if !hasRecallTool(reqs[2]) || !strings.Contains(reqs[2].System, "<recall_context>") ||
		!strings.Contains(reqs[2].System, "recall_context({ messageIndex, callId?, offset?, limit? })") {
		t.Fatalf("post-compaction Turn 2 missing recall_context tool or Layer 4a guidance:\n%s", reqs[2].System)
	}
	if reqs[2].System != reqs[3].System {
		t.Fatalf("post-compaction System prompt drifted between Turn 2 and Turn 3 (Prefix KV Cache broken)")
	}
	// Post-compaction Turn 2 messages carry <compacted_context and <unit_spine.
	turn2Wire, _ := util.MarshalNoEscape(reqs[2].Messages)
	if !strings.Contains(string(turn2Wire), "<compacted_context ") || !strings.Contains(string(turn2Wire), "<unit_spine ") {
		t.Fatalf("post-compaction Turn 2 missing <compacted_context> / <unit_spine>: %s", string(turn2Wire))
	}
	// Sideband(disabled) (reqs[4]): omits both tool and <recall_context>.
	if hasRecallTool(reqs[4]) || strings.Contains(reqs[4].System, "<recall_context>") {
		t.Fatalf("Sideband(toolsMode=disabled) must omit recall_context tool and Layer 4a guidance")
	}
}

// ============================================================================
// 5. Full E2E Adversarial Suite: 3-Mode Recall, Watermark Cursor Immunity,
//    Unified UTF-8 Coordinates (p1. + Offloaded/Oversized Args), Parallel Batch
//    & 4-Rung Escalation Ladder (60 Parallel Tool Calls under 2 KiB Budget)
// ============================================================================

func TestV200_E2E_ThreeModeRecall_WatermarkCursor_UnifiedCoords_And_Rung4(t *testing.T) {
	ctx := t.Context()

	// Large raw tool output (~62 KiB -> offloaded to p1.<sha256> when model contextTokens=128k -> effectiveLimit ~51 KiB).
	p1Prefix := "DIAG-PREFIX-死锁根因-MARKER-XYZ-"
	p1Tail := "-TAIL-VERBATIM-END-999"
	fullToolOutput := p1Prefix + strings.Repeat("trace-row-0123456789abcdef\n", 2_300) + p1Tail

	// Large raw tool arguments (> 70 KiB -> offloaded to <sha256>.json on CallRecord).
	largeArgValue := "ARGS-START-" + strings.Repeat("payload-segment-0123456789-", 2_600) + "-ARGS-END"
	largeRawArgs, _ := json.Marshal(map[string]any{"blob": largeArgValue})
	largeRawArgsStr := string(largeRawArgs)

	// Oversized raw tool arguments (> 1 MiB -> rejected with tool-arguments-too-large & argumentsOversized: true).
	oversizedRawArgs := `{"blob":"` + strings.Repeat("Z", 1_060_000) + `"}`

	// Helper to build a scripted tool-call stream.
	toolCallsStream := func(tcs ...solarisagent.ModelToolCall) solarisagent.ModelStream {
		in, out := uint64(30), uint64(20)
		evs := make([]solarisagent.ModelEvent, 0, len(tcs)+1)
		for i := range tcs {
			tc := tcs[i]
			evs = append(evs, solarisagent.ModelEvent{Kind: solarisagent.EventToolCall, ToolCall: &tc})
		}
		evs = append(evs, solarisagent.ModelEvent{
			Kind:        solarisagent.EventDone,
			StopReason:  "tools",
			Usage:       &solarisagent.Usage{Input: &in, Output: &out},
			FinalFields: []string{"input", "output"},
		})
		return &wdScriptedStream{errAt: -1, events: evs}
	}

	var (
		mu             sync.Mutex
		phase          string
		stepInPhase    int
		totalLLMCalls  atomic.Int32
		capturedReceipts = make(map[string]string) // callId -> receipt content
		nextCursorSaved  string
		hitOffsetSaved   int
		p1ToolMsgIdx     uint64
		asstOffloadIdx   uint64
		asstOversizeIdx  uint64
		p1ResumeOff      int
	)

	// Record all tool receipts sent back to the model in each request so we can assert exact wire JSON.
	captureToolReceipts := func(req solarisagent.ModelRequest) {
		for _, m := range req.Messages {
			if m["role"] == "tool" {
				cid, _ := m["callId"].(string)
				content, _ := m["content"].(string)
				if cid != "" {
					capturedReceipts[cid] = content
				}
			}
		}
	}

	proto := &v140FuncProto{
		fn: func(_ context.Context, req solarisagent.ModelRequest) (solarisagent.ModelStream, error) {
			totalLLMCalls.Add(1)
			mu.Lock()
			captureToolReceipts(req)
			curPhase := phase
			curStep := stepInPhase
			stepInPhase++
			mu.Unlock()

			// Compaction structured JSON handler:
			if req.ResponseFormat != nil && req.ResponseFormat["type"] == "json_schema" {
				last := ""
				if len(req.Messages) > 0 {
					last, _ = req.Messages[len(req.Messages)-1]["content"].(string)
				}
				switch curPhase {
				case "compact_gen1":
					// Selectively compact early units [u_1..u_6] and keep u_7 (interleaved active unit!)
					return v140TextStream(`{"spans":[
						{"action":"compact","startUnitId":"u_1","endUnitId":"u_6","summary":"Gen 1 summary of deadlock investigation and tool traces.","preservedRefs":["ref_deadlock"]},
						{"action":"keep","startUnitId":"u_7","endUnitId":"u_7","summary":null,"preservedRefs":null}
					]}`, 20, 10), nil
				case "compact_gen2":
					// Roll up c_1 + u_7 + newer units up to the latest unit into c_2 -> exercises multi-gen summaryRanges!
					_, lastU := extractCompactionUnitSpan(map[string]any{"directive": last})
					plan := fmt.Sprintf(`{"spans":[{"action":"compact","startUnitId":"c_1","endUnitId":%q,"summary":"Gen 2 rolled up summary covering c_1 and follow-up turns.","preservedRefs":["ref_gen2"]}]}`, lastU)
					return v140TextStream(plan, 20, 10), nil
				default:
					return v140TextStream(v140CompactionPlanJSON(last), 20, 10), nil
				}
			}

			switch curPhase {
			case "seed_turn1":
				// Tool step with: (1) large p1. output + >70 KiB offloaded args, (2) failing tool, (3) >1 MiB oversized args.
				if curStep == 0 {
					return toolCallsStream(
						solarisagent.ModelToolCall{ID: "tc_big_p1", Name: "dump_trace", Arguments: largeRawArgsStr},
						solarisagent.ModelToolCall{ID: "tc_err", Name: "fail_probe", Arguments: `{"target":"checkoutDeadlock_v2"}`},
						solarisagent.ModelToolCall{ID: "tc_oversize", Name: "dump_trace", Arguments: oversizedRawArgs},
					), nil
				}
				return v140TextStream("Turn 1 complete: investigated 死锁 and checkoutDeadlock_v2.", 15, 8), nil

			case "seed_turn2":
				return v140TextStream("Turn 2 complete: confirmed 死锁 mutex ordering in payment worker.", 15, 8), nil

			case "seed_turn3_keep":
				return v140TextStream("Turn 3 kept active context marker.", 10, 5), nil

			case "seed_turn4_extra":
				return v140TextStream("Turn 4 extra history for Gen-2 compaction.", 10, 5), nil

			case "recall_validation_and_search_p1":
				if curStep == 0 {
					// Parallel batch of invalid self-correction calls + valid Search calls (CJK 2-char + 1-char).
					return toolCallsStream(
						solarisagent.ModelToolCall{ID: "rc_bad_q", Name: "recall_context", Arguments: `{"startUnitId":"u_1","question":"legacy"}`},
						solarisagent.ModelToolCall{ID: "rc_bad_mix", Name: "recall_context", Arguments: `{"query":"死锁","startUnitId":"u_1"}`},
						solarisagent.ModelToolCall{ID: "rc_search_p1", Name: "recall_context", Arguments: `{"query":"死锁","limit":1}`},
						solarisagent.ModelToolCall{ID: "rc_search_1c", Name: "recall_context", Arguments: `{"query":"锁","limit":5}`},
					), nil
				}
				return v140TextStream("search-p1-done", 10, 5), nil

			case "recall_search_p2_and_range":
				if curStep == 0 {
					mu.Lock()
					cur := nextCursorSaved
					mu.Unlock()
					curArg, _ := json.Marshal(map[string]any{"query": "死锁", "cursor": cur, "limit": 5})
					return toolCallsStream(
						solarisagent.ModelToolCall{ID: "rc_search_p2", Name: "recall_context", Arguments: string(curArg)},
						solarisagent.ModelToolCall{ID: "rc_search_tamper", Name: "recall_context", Arguments: `{"query":"死锁","cursor":"rc1.AAAAAAAAAAAAAAAAAAAAAA.BBBBBBBBBBB.1.1"}`},
						solarisagent.ModelToolCall{ID: "rc_range_c1", Name: "recall_context", Arguments: `{"startUnitId":"c_1"}`},
						solarisagent.ModelToolCall{ID: "rc_range_keep", Name: "recall_context", Arguments: `{"startUnitId":"u_6","endUnitId":"u_7"}`},
						solarisagent.ModelToolCall{ID: "rc_range_inv", Name: "recall_context", Arguments: `{"startUnitId":"u_4","endUnitId":"u_1"}`},
						solarisagent.ModelToolCall{ID: "rc_range_404", Name: "recall_context", Arguments: `{"startUnitId":"u_999"}`},
					), nil
				}
				return v140TextStream("search-p2-range-done", 10, 5), nil

			case "recall_slice_coords":
				if curStep == 0 {
					mu.Lock()
					p1Idx := p1ToolMsgIdx
					hitOff := hitOffsetSaved
					resOff := p1ResumeOff
					offIdx := asstOffloadIdx
					ovIdx := asstOversizeIdx
					mu.Unlock()
					aHit, _ := json.Marshal(map[string]any{"messageIndex": p1Idx, "offset": hitOff, "limit": 64})
					aTail, _ := json.Marshal(map[string]any{"messageIndex": p1Idx, "offset": len(fullToolOutput) - len(p1Tail), "limit": 128})
					aRes, _ := json.Marshal(map[string]any{"messageIndex": p1Idx, "offset": resOff, "limit": 64})
					aArg0, _ := json.Marshal(map[string]any{"messageIndex": offIdx, "callId": "tc_big_p1", "offset": 0, "limit": 128})
					aArgEnd, _ := json.Marshal(map[string]any{"messageIndex": offIdx, "callId": "tc_big_p1", "offset": len(largeRawArgsStr) - 32, "limit": 128})
					aOv, _ := json.Marshal(map[string]any{"messageIndex": ovIdx, "callId": "tc_oversize"})
					aMB, _ := json.Marshal(map[string]any{"messageIndex": p1Idx, "offset": strings.Index(fullToolOutput, "死锁"), "limit": 1})
					aOOB, _ := json.Marshal(map[string]any{"messageIndex": p1Idx, "offset": len(fullToolOutput) + 10})
					return toolCallsStream(
						solarisagent.ModelToolCall{ID: "sl_hit", Name: "recall_context", Arguments: string(aHit)},
						solarisagent.ModelToolCall{ID: "sl_tail", Name: "recall_context", Arguments: string(aTail)},
						solarisagent.ModelToolCall{ID: "sl_resume", Name: "recall_context", Arguments: string(aRes)},
						solarisagent.ModelToolCall{ID: "sl_arg0", Name: "recall_context", Arguments: string(aArg0)},
						solarisagent.ModelToolCall{ID: "sl_arg_end", Name: "recall_context", Arguments: string(aArgEnd)},
						solarisagent.ModelToolCall{ID: "sl_oversize", Name: "recall_context", Arguments: string(aOv)},
						solarisagent.ModelToolCall{ID: "sl_multibyte", Name: "recall_context", Arguments: string(aMB)},
						solarisagent.ModelToolCall{ID: "sl_oob", Name: "recall_context", Arguments: string(aOOB)},
					), nil
				}
				return v140TextStream("slice-done", 10, 5), nil

			case "recall_slice_corrupt_artifact":
				if curStep == 0 {
					mu.Lock()
					p1Idx := p1ToolMsgIdx
					mu.Unlock()
					aCorrupt, _ := json.Marshal(map[string]any{"messageIndex": p1Idx, "offset": 0, "limit": 64})
					return toolCallsStream(
						solarisagent.ModelToolCall{ID: "sl_corrupt", Name: "recall_context", Arguments: string(aCorrupt)},
					), nil
				}
				return v140TextStream("corrupt-checked", 10, 5), nil

			default:
				return v140TextStream("ok", 10, 5), nil
			}
		},
	}

	dumpTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "dump_trace",
		Description: "Return large diagnostic trace output",
		Parameters:  map[string]any{"type": "object", "properties": map[string]any{"blob": map[string]any{"type": "string"}}},
		Execute: func(_ context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			return fullToolOutput, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool dump_trace: %v", err)
	}
	failTool, err := solarisagent.DefineTool(solarisagent.ToolOptions{
		Name:        "fail_probe",
		Description: "Always fails for isError verification",
		Parameters:  map[string]any{"type": "object", "properties": map[string]any{"target": map[string]any{"type": "string"}}},
		Execute: func(_ context.Context, _ any, _ solarisagent.ToolContext) (any, error) {
			return nil, solarisagent.NewServiceError("probe-failed", 500, "simulated deadlock probe error", nil)
		},
	})
	if err != nil {
		t.Fatalf("DefineTool fail_probe: %v", err)
	}

	prov := map[string]any{
		"id":      "mock",
		"type":    "chat-completions",
		"baseUrl": "https://mock.invalid/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "KEY"},
		"models":  []any{map[string]any{"id": "m1", "contextTokens": 128_000, "maxOutputTokens": 8_192}},
	}
	prof, err := solarisagent.DefineProfile(solarisagent.ProfileOptions{
		ID:           "main",
		Instructions: "Investigate issues carefully.",
		Models:       solarisagent.ProfileModelsOptions{Default: "mock/m1", Allowed: []string{"mock/m1"}},
		Tools:        []string{"dump_trace", "fail_probe"},
		Context: &solarisagent.ContextOptions{
			Compaction: &solarisagent.CompactionOptions{},
			Recall:     &solarisagent.RecallConfig{MaxPageBytes: intPtrV2(8_192), SpineMaxBytes: intPtrV2(2_048)},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	dataDir := filepath.Join(t.TempDir(), "e2e-v2")
	srv, err := solarisagent.CreateAgentServer(ctx, solarisagent.AgentServerOptions{
		DataDir:           dataDir,
		Providers:         []map[string]any{prov},
		Profiles:          []*solarisagent.ProfileDefinition{prof},
		DefaultProfileID:  "main",
		RegisteredTools:   []*solarisagent.ToolDefinition{dumpTool, failTool},
		ResolveCredential: func(context.Context, string) (string, error) { return "sk", nil },
		Protocol:          proto,
	})
	if err != nil {
		t.Fatalf("CreateAgentServer: %v", err)
	}
	defer func() { _ = srv.Close(context.Background()) }()

	sess, err := srv.CreateSession(ctx, solarisagent.CreateSessionOptions{SessionID: "s-e2e-v2"})
	if err != nil {
		t.Fatalf("CreateSession: %v", err)
	}
	fg, _ := sess.Conversations().Foreground()

	setPhase := func(p string) {
		mu.Lock()
		phase = p
		stepInPhase = 0
		mu.Unlock()
	}

	// Seed 3 turns before Gen-1 compaction:
	// Turn 1: u_1 (user), u_2 (assistant+3 tools), u_3 (assistant)
	// Turn 2: u_4 (user), u_5 (assistant)
	// Turn 3: u_6 (user), u_7 (assistant -> kept active in Gen-1!)
	setPhase("seed_turn1")
	if _, err := fg.Submit(ctx, "请排查数据库连接死锁与 checkoutDeadlock_v2 "+strings.Repeat("背景描述 ", 80)); err != nil {
		t.Fatalf("Submit turn 1: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 1: %v", err)
	}

	// Locate physical indices of the p1. tool receipt & assistant message with toolCalls!
	msgs1, err := fg.Messages()
	if err != nil {
		t.Fatalf("Messages: %v", err)
	}
	for _, m := range msgs1 {
		idx, _ := util.ParseSafeNonNegInt(m["index"])
		if m["role"] == "tool" && m["callId"] == "tc_big_p1" {
			p1ToolMsgIdx = idx
		}
		if m["role"] == "assistant" {
			if tcs, ok := m["toolCalls"].([]any); ok && len(tcs) == 3 {
				asstOffloadIdx = idx
				asstOversizeIdx = idx
			}
		}
	}
	if p1ToolMsgIdx == 0 || asstOffloadIdx == 0 {
		t.Fatalf("failed to locate seeded p1 tool message / assistant toolCalls message: p1=%d asst=%d", p1ToolMsgIdx, asstOffloadIdx)
	}

	setPhase("seed_turn2")
	if _, err := fg.Submit(ctx, "继续检查 payment 死锁堆栈 "+strings.Repeat("日志详情 ", 80)); err != nil {
		t.Fatalf("Submit turn 2: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 2: %v", err)
	}

	setPhase("seed_turn3_keep")
	if _, err := fg.Submit(ctx, "保留这个活跃单元 "+strings.Repeat("active ", 60)); err != nil {
		t.Fatalf("Submit turn 3: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 3: %v", err)
	}

	// Gen-1 compaction: c_1 covers u_1..u_6, u_7 stays kept in active context!
	setPhase("compact_gen1")
	cr1, err := fg.Compact(ctx, solarisagent.CompactOptions{})
	if err != nil || !cr1.Compacted {
		t.Fatalf("Gen-1 Compact failed: res=%+v err=%v", cr1, err)
	}

	// Step A + B1: Run validation + Search page 1 (limit=1) + single-char CJK search ("锁").
	callsBeforeRecall := totalLLMCalls.Load()
	setPhase("recall_validation_and_search_p1")
	if _, err := fg.Submit(ctx, "Run validation and search page 1"); err != nil {
		t.Fatalf("Submit recall search p1: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle recall search p1: %v", err)
	}
	// Exactly 2 model calls (1 emitting 4 parallel recall_context calls, 1 final reply) -> ZERO recall LLM calls!
	if got := totalLLMCalls.Load() - callsBeforeRecall; got != 2 {
		t.Fatalf("expected exactly 2 model calls (0 auxiliary recall LLM calls), got %d", got)
	}

	decodeReceipt := func(cid string) map[string]any {
		t.Helper()
		mu.Lock()
		raw := capturedReceipts[cid]
		mu.Unlock()
		if raw == "" {
			t.Fatalf("missing captured tool receipt for %q", cid)
		}
		if util.SerializedInnerJSONBytes(raw) > 8_192 {
			t.Fatalf("receipt %q exceeded configured maxPageBytes 8192: got %d", cid, util.SerializedInnerJSONBytes(raw))
		}
		var obj map[string]any
		if err := json.Unmarshal([]byte(raw), &obj); err != nil {
			t.Fatalf("receipt %q is not valid JSON: %v\nraw=%s", cid, err, raw)
		}
		return obj
	}

	// Check invalid self-correction error payloads.
	badQ := decodeReceipt("rc_bad_q")
	if errObj, _ := badQ["error"].(map[string]any); errObj == nil || errObj["code"] != "invalid-arguments" {
		t.Fatalf("expected invalid-arguments for removed legacy question field, got %#v", badQ)
	}
	badMix := decodeReceipt("rc_bad_mix")
	if errObj, _ := badMix["error"].(map[string]any); errObj == nil || errObj["code"] != "invalid-arguments" {
		t.Fatalf("expected invalid-arguments for conflicting query+startUnitId, got %#v", badMix)
	}

	// Check Search page 1 & extract watermark nextCursor + hitOffset on p1ToolMsgIdx!
	s1 := decodeReceipt("rc_search_p1")
	if s1["mode"] != "search" || s1["status"] != "ok" || s1["hasMore"] != true {
		t.Fatalf("unexpected Search page 1 receipt: %#v", s1)
	}
	nextCur, _ := s1["nextCursor"].(string)
	if !strings.HasPrefix(nextCur, "rc1.") {
		t.Fatalf("expected rc1.* nextCursor, got %q", nextCur)
	}
	nextCursorSaved = nextCur

	// Check single-char CJK "锁" search hits and extract hitOffset for p1ToolMsgIdx!
	s1c := decodeReceipt("rc_search_1c")
	s1cHits, _ := s1c["hits"].([]any)
	if len(s1cHits) < 2 {
		t.Fatalf("expected >= 2 hits for single-char CJK query '锁', got %#v", s1c)
	}
	foundP1Hit := false
	for _, hRaw := range s1cHits {
		hObj, _ := hRaw.(map[string]any)
		mms, _ := hObj["matchedMessages"].([]any)
		for _, mmRaw := range mms {
			mm, _ := mmRaw.(map[string]any)
			if idx, ok := util.ParseSafeNonNegInt(mm["messageIndex"]); ok && idx == p1ToolMsgIdx {
				if off, okO := util.ParseSafeNonNegInt(mm["hitOffset"]); okO {
					hitOffsetSaved = int(off)
					foundP1Hit = true
				}
			}
		}
	}
	if !foundP1Hit || hitOffsetSaved != strings.Index(fullToolOutput, "锁") {
		t.Fatalf("expected p1. tool message hitOffset == %d (UTF-8 byte offset of '锁'), found=%v got=%d (s1c=%#v)",
			strings.Index(fullToolOutput, "锁"), foundP1Hit, hitOffsetSaved, s1c)
	}

	// Step B2: Seed another turn AND commit Gen-2 compaction (`c_2` rolling up `c_1` + `u_7` + new turns)!
	setPhase("seed_turn4_extra")
	if _, err := fg.Submit(ctx, "新增包含死锁字样的第4轮 "+strings.Repeat("pad ", 80)); err != nil {
		t.Fatalf("Submit turn 4: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle turn 4: %v", err)
	}
	setPhase("compact_gen2")
	cr2, err := fg.Compact(ctx, solarisagent.CompactOptions{})
	if err != nil || !cr2.Compacted {
		t.Fatalf("Gen-2 Compact failed: res=%+v err=%v", cr2, err)
	}

	// Step B3 + C: Paginate Search page 2 using watermark cursor from BEFORE Gen-2 c_2!
	// ALSO test Range(c_1) through Gen-2 summaryRanges, Range(u_6..u_7), inverted 400, unknown 404, tampered cursor.
	callsBeforeP2 := totalLLMCalls.Load()
	setPhase("recall_search_p2_and_range")
	if _, err := fg.Submit(ctx, "Run search p2 across c_2 and range checks"); err != nil {
		t.Fatalf("Submit search p2 & range: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle search p2 & range: %v", err)
	}
	if got := totalLLMCalls.Load() - callsBeforeP2; got != 2 {
		t.Fatalf("expected 0 auxiliary recall LLM calls during 6-call recall batch, got total=%d", got)
	}

	// Search page 2 MUST succeed with same totalMatched as page 1 (frozen at watermark, immune to new c_2 turn 4)!
	s2 := decodeReceipt("rc_search_p2")
	if s2["mode"] != "search" || s2["status"] != "ok" || s2["totalMatched"] != s1["totalMatched"] {
		t.Fatalf("watermark cursor failed across Gen-2 compaction: p1.total=%v p2=%#v", s1["totalMatched"], s2)
	}
	// Verify page 1 and page 2 hits are completely disjoint!
	s1FirstUID := s1["hits"].([]any)[0].(map[string]any)["unitId"].(string)
	for _, hRaw := range s2["hits"].([]any) {
		if uid := hRaw.(map[string]any)["unitId"].(string); uid == s1FirstUID {
			t.Fatalf("duplicate hit %q across watermark-paginated pages", uid)
		}
	}

	// Tampered cursor -> 400 invalid-arguments (invalid-cursor).
	tamper := decodeReceipt("rc_search_tamper")
	if errObj, _ := tamper["error"].(map[string]any); errObj == nil || errObj["code"] != "invalid-arguments" {
		t.Fatalf("expected invalid-arguments for tampered cursor, got %#v", tamper)
	}

	// Range(c_1) AFTER Gen-2 rolled c_1 into c_2 MUST resolve cleanly via summaryRanges!
	rc1 := decodeReceipt("rc_range_c1")
	if rc1["mode"] != "range" {
		t.Fatalf("expected Range(c_1) resolved via Gen-2 summaryRanges, got %#v", rc1)
	}
	// Verify full fidelity (callId, callRef, isError: true, artifactRef: p1.*, toolCalls, resumeOffset) in u_2!
	var sawP1Tool, sawErrTool, sawOffloadArgs bool
	for _, uRaw := range rc1["units"].([]any) {
		uObj := uRaw.(map[string]any)
		msgs, _ := uObj["messages"].([]any)
		for _, mRaw := range msgs {
			mObj := mRaw.(map[string]any)
			if mObj["role"] == "tool" && mObj["callId"] == "tc_big_p1" {
				if aref, _ := mObj["artifactRef"].(string); strings.HasPrefix(aref, "p1.") {
					sawP1Tool = true
				}
				if ro, ok := util.ParseSafeNonNegInt(mObj["resumeOffset"]); ok && ro > 0 {
					p1ResumeOff = int(ro)
				}
			}
			if mObj["role"] == "tool" && mObj["callId"] == "tc_err" && mObj["isError"] == true {
				sawErrTool = true
			}
			if mObj["role"] == "assistant" {
				tcs, _ := mObj["toolCalls"].([]any)
				for _, tcRaw := range tcs {
					tcObj := tcRaw.(map[string]any)
					if tcObj["id"] == "tc_big_p1" {
						if ab, ok := util.ParseSafeNonNegInt(tcObj["argumentsBytes"]); ok && int(ab) == len(largeRawArgsStr) {
							sawOffloadArgs = true
						}
					}
				}
			}
		}
	}
	if !sawP1Tool || !sawErrTool || !sawOffloadArgs || p1ResumeOff == 0 {
		t.Fatalf("Range(c_1) fidelity check failed: p1=%v err=%v offloadArgs=%v resumeOff=%d\nrc1=%#v",
			sawP1Tool, sawErrTool, sawOffloadArgs, p1ResumeOff, rc1)
	}

	// Inverted range -> 400 invalid-arguments; unknown unit -> 404 recall-not-found.
	if inv := decodeReceipt("rc_range_inv"); inv["error"].(map[string]any)["code"] != "invalid-arguments" {
		t.Fatalf("expected invalid-arguments for inverted range, got %#v", inv)
	}
	if nf := decodeReceipt("rc_range_404"); nf["error"].(map[string]any)["code"] != "recall-not-found" {
		t.Fatalf("expected recall-not-found for u_999, got %#v", nf)
	}

	// Step D: MessageSlice lossless UTF-8 coordinate alignment across p1., offloaded args, oversized args, multibyte limit=1, OOB.
	setPhase("recall_slice_coords")
	if _, err := fg.Submit(ctx, "Run MessageSlice checks"); err != nil {
		t.Fatalf("Submit slice: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle slice: %v", err)
	}

	// 1. Slice at Search hitOffset starts right at "锁"!
	slHit := decodeReceipt("sl_hit")
	if txt, _ := slHit["text"].(string); !strings.HasPrefix(txt, "锁") {
		t.Fatalf("MessageSlice at Search hitOffset=%d did not start with '锁': got %#v", hitOffsetSaved, slHit)
	}
	// 2. Slice at tail of p1. artifact (> 20 KiB, far past preview!) reads verbatim tail with done=true!
	slTail := decodeReceipt("sl_tail")
	if slTail["text"] != p1Tail || slTail["done"] != true || int(slTail["totalBytes"].(float64)) != len(fullToolOutput) {
		t.Fatalf("MessageSlice transparent p1. tail mismatch: %#v", slTail)
	}
	// 3. Slice at Range resumeOffset matches exact UTF-8 byte slice of fullToolOutput!
	slRes := decodeReceipt("sl_resume")
	if txt, _ := slRes["text"].(string); !strings.HasPrefix(fullToolOutput[p1ResumeOff:], txt) || len(txt) == 0 {
		t.Fatalf("MessageSlice at Range resumeOffset=%d misaligned: got %#v", p1ResumeOff, slRes)
	}
	// 4. Slice offloaded >70 KiB tool call arguments at offset 0 and end!
	slArg0 := decodeReceipt("sl_arg0")
	if txt, _ := slArg0["text"].(string); !strings.HasPrefix(largeRawArgsStr, txt) || int(slArg0["totalBytes"].(float64)) != len(largeRawArgsStr) {
		t.Fatalf("MessageSlice offloaded callId offset 0 mismatch: %#v", slArg0)
	}
	slArgEnd := decodeReceipt("sl_arg_end")
	if txt, _ := slArgEnd["text"].(string); !strings.HasSuffix(largeRawArgsStr, txt) || slArgEnd["done"] != true {
		t.Fatalf("MessageSlice offloaded callId end mismatch: %#v", slArgEnd)
	}
	// 5. Slice >1 MiB oversized tool call returns { oversized: true, text: "", done: true }!
	slOv := decodeReceipt("sl_oversize")
	if slOv["oversized"] != true || slOv["text"] != "" || slOv["done"] != true {
		t.Fatalf("MessageSlice oversized callId mismatch: %#v", slOv)
	}
	// 6. Multibyte UTF-8 with limit=1 strictly advances 1 full 3-byte codepoint ("死")!
	slMB := decodeReceipt("sl_multibyte")
	if slMB["text"] != "死" || int(slMB["nextOffset"].(float64))-int(slMB["offset"].(float64)) != 3 {
		t.Fatalf("MessageSlice multibyte limit=1 failed to advance 1 rune (3 bytes): %#v", slMB)
	}
	// 7. Offset > totalBytes returns 400 invalid-arguments!
	if slOOB := decodeReceipt("sl_oob"); slOOB["error"].(map[string]any)["code"] != "invalid-arguments" {
		t.Fatalf("expected invalid-arguments for OOB offset, got %#v", slOOB)
	}

	// Verify ZERO recall_context tool calls created secondary continuation (`p1.`)!
	allFacts, err := fg.ToolFacts()
	if err != nil {
		t.Fatalf("ToolFacts: %v", err)
	}
	for _, f := range allFacts {
		if f["name"] == "recall_context" {
			if _, hasCont := f["continuation"]; hasCont && f["continuation"] != nil {
				t.Fatalf("recall_context MUST NEVER attach continuation: %#v", f)
			}
		}
	}

	// Corrupt backing continuation artifact on disk -> MessageSlice MUST return 503 artifact-unavailable!
	artDir := filepath.Join(dataDir, "sessions", "s-e2e-v2", "artifacts")
	artEntries, err := os.ReadDir(artDir)
	if err != nil {
		t.Fatalf("ReadDir artifacts: %v", err)
	}
	for _, e := range artEntries {
		if strings.HasSuffix(e.Name(), ".json") {
			p := filepath.Join(artDir, e.Name())
			if raw, rErr := os.ReadFile(p); rErr == nil && strings.Contains(string(raw), p1Tail) {
				if wErr := os.WriteFile(p, []byte("CORRUPTED_BYTES"), 0o600); wErr != nil {
					t.Fatalf("corrupt artifact: %v", wErr)
				}
			}
		}
	}
	setPhase("recall_slice_corrupt_artifact")
	if _, err := fg.Submit(ctx, "Slice corrupted p1 artifact"); err != nil {
		t.Fatalf("Submit corrupt slice: %v", err)
	}
	if err := fg.WhenIdle(ctx); err != nil {
		t.Fatalf("WhenIdle corrupt slice: %v", err)
	}
	slCorrupt := decodeReceipt("sl_corrupt")
	if errObj, _ := slCorrupt["error"].(map[string]any); errObj == nil || errObj["code"] != "artifact-unavailable" {
		t.Fatalf("expected 503 artifact-unavailable on tampered backing artifact, got %#v", slCorrupt)
	}
}

// ============================================================================
// 6. Rewind Stale-Cursor Rejection, Active Stub, and Rung 4 (60 Tool Calls)
// ============================================================================

func TestV200_RewindStaleCursor_InActiveContextStub_And_Rung4SixtyToolCalls(t *testing.T) {
	// 1. Rewind stale-cursor detection & keep unit in_active_context stub.
	rawMsgs := []map[string]any{
		{"index": uint64(0), "role": "user", "content": "alpha deadlock event 1"},
		{"index": uint64(1), "role": "assistant", "content": "fixed alpha deadlock 1"},
		{"index": uint64(2), "role": "user", "content": "beta deadlock event 2"},
		{"index": uint64(3), "role": "assistant", "content": "kept active response"},
	}
	indexed := make([]rtcontext.IndexedMessage, len(rawMsgs))
	for i, m := range rawMsgs {
		indexed[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: m}
	}
	compView := &records.CompactionViewRecord{
		ViewID:                 "cv_1",
		ConversationID:         "main",
		CoveredThroughSeq:      5,
		CoveredThroughMsgIndex: 3,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				SummaryID:     "c_1",
				StartUnitID:   "u_1",
				EndUnitID:     "u_3",
				StartMsgIndex: 0,
				EndMsgIndex:   2,
				Summary:       "compacted 0..2",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
					{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 2},
				},
			},
			{
				Kind:          "keep",
				StartUnitID:   "u_4",
				EndUnitID:     "u_4",
				StartMsgIndex: 3,
				EndMsgIndex:   3,
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_4", StartMsgIndex: 3, EndMsgIndex: 3},
				},
			},
		},
	}

	env := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    rawMsgs,
		Indexed:        indexed,
		CompactionView: compView,
		BudgetBytes:    definitions.DefaultRecallMaxPageBytes,
	}

	// Range spanning compacted u_3 and kept u_4 emits full u_3 and lightweight in_active_context stub for u_4.
	rRes, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "u_3",
		EndUnitID:   "u_4",
		Detail:      rtcontext.RecallDetailCompact,
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(range u_3..u_4): %v", err)
	}
	rUnits := rRes["units"].([]map[string]any)
	if len(rUnits) != 2 || rUnits[0]["status"] != "compacted" || rUnits[1]["status"] != "in_active_context" {
		t.Fatalf("expected [compacted, in_active_context], got %#v", rUnits)
	}
	if _, hasMsgs := rUnits[1]["messages"]; hasMsgs {
		t.Fatalf("in_active_context stub MUST NOT duplicate active messages: %#v", rUnits[1])
	}

	// Issue Search cursor at watermark=2, then simulate rewind to msgIndex=1 -> 400 invalid-arguments { reason: "stale-cursor" }.
	lim1 := 1
	sPage1, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
		Mode:  rtcontext.RecallModeSearch,
		Query: "deadlock",
		Limit: &lim1,
	})
	if err != nil {
		t.Fatalf("ExecuteRecall(search): %v", err)
	}
	cur, _ := sPage1["nextCursor"].(string)
	if !strings.HasPrefix(cur, "rc1.") {
		t.Fatalf("expected rc1.* cursor, got %q", cur)
	}
	rewoundView := rtcontext.TrimCompactionViewToMessages(compView, 1)
	rewoundEnv := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    rawMsgs[:2],
		Indexed:        indexed[:2],
		CompactionView: rewoundView,
		BudgetBytes:    definitions.DefaultRecallMaxPageBytes,
	}
	_, _, staleErr := rtcontext.ExecuteRecall(rewoundEnv, rtcontext.RecallArgs{
		Mode:   rtcontext.RecallModeSearch,
		Query:  "deadlock",
		Cursor: cur,
	})
	se, ok := errors.AsServiceError(staleErr)
	if !ok || se.Code != "invalid-arguments" || se.Details["field"] != "cursor" || se.Details["reason"] != "stale-cursor" {
		t.Fatalf("expected 400 invalid-arguments(field=cursor, reason=stale-cursor), got %v", staleErr)
	}

	// 2. Rung 4 ultra-wide single-unit safety valve: 60 parallel tool calls + 60 tool receipts under tight 2 KiB budget!
	tcs := make([]any, 60)
	wideMsgs := make([]map[string]any, 0, 61)
	for i := range 60 {
		tcs[i] = map[string]any{
			"id":        fmt.Sprintf("call_%02d", i),
			"callRef":   fmt.Sprintf("ref_%02d", i),
			"name":      fmt.Sprintf("parallel_worker_tool_%02d", i),
			"arguments": fmt.Sprintf(`{"index":%d,"payload":"%s"}`, i, strings.Repeat("x", 120)),
		}
	}
	wideMsgs = append(wideMsgs, map[string]any{
		"index":     uint64(0),
		"role":      "assistant",
		"content":   "Launching 60 parallel workers",
		"toolCalls": tcs,
	})
	for i := range 60 {
		wideMsgs = append(wideMsgs, map[string]any{
			"index":   uint64(i + 1),
			"role":    "tool",
			"callId":  fmt.Sprintf("call_%02d", i),
			"callRef": fmt.Sprintf("ref_%02d", i),
			"name":    fmt.Sprintf("parallel_worker_tool_%02d", i),
			"content": fmt.Sprintf("worker-%02d output %s", i, strings.Repeat("y", 200)),
		})
	}
	wideIndexed := make([]rtcontext.IndexedMessage, len(wideMsgs))
	for i, m := range wideMsgs {
		wideIndexed[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: m}
	}
	wideView := &records.CompactionViewRecord{
		ViewID:                 "cv_wide",
		ConversationID:         "main",
		CoveredThroughSeq:      62,
		CoveredThroughMsgIndex: 60,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				SummaryID:     "c_1",
				StartUnitID:   "u_1",
				EndUnitID:     "u_1",
				StartMsgIndex: 0,
				EndMsgIndex:   60,
				Summary:       "Compacted 60-way parallel tool batch.",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 60},
				},
			},
		},
	}

	wideRes, wideRaw, err := rtcontext.ExecuteRecall(rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    wideMsgs,
		Indexed:        wideIndexed,
		CompactionView: wideView,
		BudgetBytes:    definitions.MinRecallMaxPageBytes, // Tight 2 KiB floor!
	}, rtcontext.RecallArgs{
		Mode:        rtcontext.RecallModeRange,
		StartUnitID: "u_1",
		EndUnitID:   "u_1",
		Detail:      rtcontext.RecallDetailCompact,
	})
	if err != nil {
		t.Fatalf("Rung 4 ExecuteRecall(60 parallel tool calls): %v", err)
	}
	if util.SerializedInnerJSONBytes(wideRaw) > definitions.MinRecallMaxPageBytes {
		t.Fatalf("Rung 4 receipt exceeded tight 2048 B budget: got %d", util.SerializedInnerJSONBytes(wideRaw))
	}
	wideUnits := wideRes["units"].([]map[string]any)
	if len(wideUnits) != 1 || wideUnits[0]["unitPartial"] != true || wideUnits[0]["kind"] != "tool_step" {
		t.Fatalf("expected Rung 4 unitPartial=true kind=tool_step, got %#v", wideUnits)
	}
	if _, hasUnitTC := wideUnits[0]["omittedToolCallsCount"]; hasUnitTC {
		t.Fatalf("omittedToolCallsCount MUST NOT be duplicated at unit level: %#v", wideUnits[0])
	}
	omRange, ok := wideUnits[0]["omittedMessageRange"].(map[string]any)
	if !ok || omRange["endMsgIndex"] != uint64(60) {
		t.Fatalf("expected Rung 4 omittedMessageRange object ending at 60, got %#v", wideUnits[0])
	}
	if msgs, _ := wideUnits[0]["messages"].([]map[string]any); len(msgs) > 0 {
		if _, hasOld := msgs[0]["toolCallsTruncated"]; hasOld {
			t.Fatalf("Rung 4 assistant message MUST NOT emit legacy toolCallsTruncated key: %#v", msgs[0])
		}
		if omTC, _ := msgs[0]["omittedToolCallsCount"].(int); omTC <= 0 {
			t.Fatalf("expected positive omittedToolCallsCount on truncated Rung 4 assistant message, got %#v", msgs[0])
		}
	}
}

// ============================================================================
// 7. Cross-Language Bit-Exact Golden Parity: 5-Part Cursor, Pure-Codepoint
//    Tokenizer, and 3-Doc BM25F Corpus Scores
// ============================================================================

func TestV200_GoldenParity_CursorTokenizerAndBM25F(t *testing.T) {
	// 1. Golden 5-part 128-bit cursor & wmTag11 lineage tag.
	wmMsg := map[string]any{
		"role":      "assistant",
		"createdAt": "2026-12-18T00:00:00.000Z",
		"turnId":    "t_1",
		"content":   "done",
	}
	gotTag := rtcontext.ComputeWatermarkTag(wmMsg)
	if gotTag != "XkVpuNpSv34" {
		t.Fatalf("ComputeWatermarkTag = %q, want %q", gotTag, "XkVpuNpSv34")
	}
	gotCur := rtcontext.EncodeRecallCursor("main", gotTag, "deadlock_fix", 42, 8)
	const wantCur = "rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.8"
	if gotCur != wantCur {
		t.Fatalf("EncodeRecallCursor = %q, want %q", gotCur, wantCur)
	}
	decTag, decWM, decRank, err := rtcontext.DecodeRecallCursor("main", "deadlock_fix", wantCur)
	if err != nil || decTag != "XkVpuNpSv34" || decWM != 42 || decRank != 8 {
		t.Fatalf("DecodeRecallCursor(%q) = (%q, %d, %d, %v)", wantCur, decTag, decWM, decRank, err)
	}
	// Reject leading-zero and uppercase base36 encodings with 400 invalid-cursor.
	for _, badCur := range []string{
		"rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.016.8",
		"rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.16.08",
		"rc1.Rz11czeiLupTDk5MIfq52A.XkVpuNpSv34.1A.8",
		"rc1.Rz11czeiLupTDk5MIfq52A.16.8", // legacy 4-part cursor
	} {
		_, _, _, decErr := rtcontext.DecodeRecallCursor("main", "deadlock_fix", badCur)
		se, ok := errors.AsServiceError(decErr)
		if !ok || se.Code != "invalid-arguments" || se.Details["field"] != "cursor" || se.Details["reason"] != "invalid-cursor" {
			t.Fatalf("DecodeRecallCursor(%q) = %v, want 400 invalid-cursor", badCur, decErr)
		}
	}

	// 2. Golden pure-codepoint zero-stdlib tokenizer vectors.
	type tokPair struct {
		term   string
		weight int64
	}
	tokCases := []struct {
		input string
		want  []tokPair
	}{
		{
			input: "parse_HTTPResponse2",
			want: []tokPair{
				{"parse_httpresponse2", 1000},
				{"parse", 1000},
				{"http", 1000},
				{"response", 1000},
				{"2", 1000},
			},
		},
		{
			input: "foo_foo",
			want: []tokPair{
				{"foo_foo", 1000},
				{"foo", 1000},
				{"foo", 1000},
			},
		},
		{
			input: "死锁恢复",
			want: []tokPair{
				{"死锁", 1000},
				{"锁恢", 1000},
				{"恢复", 1000},
				{"死", 350},
				{"锁", 350},
				{"恢", 350},
				{"复", 350},
			},
		},
		{
			input: "锁",
			want:  []tokPair{{"锁", 1000}},
		},
		{
			input: "café 🚀 ___",
			want:  []tokPair{{"café", 1000}},
		},
	}
	for _, tc := range tokCases {
		gotToks := rtcontext.TokenizeRecallText(tc.input)
		gotPairs := make([]tokPair, len(gotToks))
		for i, tok := range gotToks {
			gotPairs[i] = tokPair{tok.Term, tok.Weight}
		}
		if !slices.Equal(gotPairs, tc.want) {
			t.Errorf("TokenizeRecallText(%q)\n  got:  %+v\n  want: %+v", tc.input, gotPairs, tc.want)
		}
	}

	// 3. Golden 3-Doc BM25F corpus exact integer scores & matchedFields.
	rawMsgs := []map[string]any{
		{"index": uint64(0), "role": "user", "content": "investigate parse_HTTPResponse2 deadlock"},
		{
			"index": uint64(1), "role": "assistant", "content": "checking logs",
			"toolCalls": []any{
				map[string]any{
					"id":        "call_1",
					"callRef":   "cref_1",
					"name":      "grep_logs",
					"arguments": `{"pattern":"deadlock"}`,
				},
			},
		},
		{
			"index": uint64(2), "role": "tool", "callId": "call_1", "callRef": "cref_1",
			"name": "grep_logs", "content": "found HTTPResponse2 timeout in worker",
		},
		{
			"index": uint64(3), "role": "event", "event": "delegation_settled",
			"content": "child finished café check",
		},
	}
	indexed := make([]rtcontext.IndexedMessage, len(rawMsgs))
	for i, m := range rawMsgs {
		indexed[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: m}
	}
	compView := &records.CompactionViewRecord{
		ViewID:                 "cv_golden",
		ConversationID:         "main",
		CoveredThroughSeq:      5,
		CoveredThroughMsgIndex: 3,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				SummaryID:     "c_1",
				StartUnitID:   "u_1",
				EndUnitID:     "u_3",
				StartMsgIndex: 0,
				EndMsgIndex:   3,
				Summary:       "golden 3-doc corpus",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 2},
					{UnitID: "u_3", StartMsgIndex: 3, EndMsgIndex: 3},
				},
			},
		},
	}
	env := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    rawMsgs,
		Indexed:        indexed,
		CompactionView: compView,
		BudgetBytes:    definitions.DefaultRecallMaxPageBytes,
	}

	type wantHit struct {
		unitID string
		score  int64
		fields []string
	}
	bm25Cases := []struct {
		query string
		want  []wantHit
	}{
		{"deadlock", []wantHit{{"u_1", 5166, []string{"user"}}, {"u_2", 2776, []string{"tool"}}}},
		{"HTTPResponse2", []wantHit{{"u_1", 15498, []string{"user"}}, {"u_2", 14126, []string{"tool"}}}},
		{"u_3", []wantHit{{"u_3", 15661, []string{"sig"}}}},
		{"call_1", []wantHit{{"u_2", 12837, []string{"sig"}}}},
		{"grep", []wantHit{{"u_2", 12837, []string{"sig"}}}},
		{"café", []wantHit{{"u_3", 11444, []string{"assistant"}}}},
	}
	for _, tc := range bm25Cases {
		res, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{
			Mode:  rtcontext.RecallModeSearch,
			Query: tc.query,
		})
		if err != nil {
			t.Fatalf("ExecuteRecall(query=%q): %v", tc.query, err)
		}
		hits, _ := res["hits"].([]map[string]any)
		if len(hits) != len(tc.want) {
			t.Fatalf("query=%q: len(hits)=%d, want %d (hits=%#v)", tc.query, len(hits), len(tc.want), hits)
		}
		for i, w := range tc.want {
			gotUID, _ := hits[i]["unitId"].(string)
			gotScore, _ := hits[i]["score"].(int64)
			gotFields, _ := hits[i]["matchedFields"].([]string)
			if gotUID != w.unitID || gotScore != w.score || !slices.Equal(gotFields, w.fields) {
				t.Errorf("query=%q hit[%d] = (%q, %d, %v), want (%q, %d, %v)",
					tc.query, i, gotUID, gotScore, gotFields, w.unitID, w.score, w.fields)
			}
			if gotUID == "u_2" && hits[i]["kind"] != "tool_step" {
				t.Errorf("query=%q u_2 kind = %v, want tool_step", tc.query, hits[i]["kind"])
			}
		}
	}

	// Wildcard "*" emits score=0 and non-empty matchedFields in canonical order.
	wRes, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "*"})
	if err != nil {
		t.Fatalf("ExecuteRecall(*): %v", err)
	}
	wHits := wRes["hits"].([]map[string]any)
	if len(wHits) != 3 || wHits[0]["unitId"] != "u_3" || wHits[0]["score"] != int64(0) ||
		!slices.Equal(wHits[0]["matchedFields"].([]string), []string{"sig", "assistant"}) {
		t.Fatalf("unexpected wildcard hits: %#v", wHits)
	}
}

// ============================================================================
// 8. Adversarial Parity Suite: Query Cap, Hard Budget-Too-Small, Rewind Stale
//    Lineage (Trailing Keep / RawTail / Re-Compacted Branch), Multi-Gen Leaf
//    Bounds, Anti-Echo Assistant Prose, and Canonical Wire Schemas
// ============================================================================

func TestV200_Adversarial_BudgetQueryCap_RewindLineage_MultiGenLeafBounds_And_WireSchema(t *testing.T) {
	// 1. High-escape query (> 512 serialized bytes) rejected with 400 invalid-query.
	_, err := rtcontext.ParseRecallArguments(map[string]any{
		"query": strings.Repeat(`"`, 260), // 260 quotes -> 520 serialized inner bytes > 512!
	})
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "invalid-arguments" || se.Details["field"] != "query" || se.Details["reason"] != "invalid-query" {
		t.Fatalf("expected 400 invalid-arguments(query, invalid-query), got %v", err)
	}

	// 2. Hard terminal budget enforcement (BudgetBytes=80 -> 400 budget-too-small across all 3 modes).
	baseMsgs := []map[string]any{
		{"index": uint64(0), "role": "user", "createdAt": "2026-12-18T00:00:00.000Z", "turnId": "t1", "content": "deadlock alpha"},
		{"index": uint64(1), "role": "event", "event": "route_handoff", "createdAt": "2026-12-18T00:00:01.000Z", "content": "handoff note"},
		{"index": uint64(2), "role": "tool", "callId": "call_err_1", "callRef": "cref_err_1", "name": "db_exec", "isError": true, "createdAt": "2026-12-18T00:00:02.000Z", "content": "deadlock error details"},
		// Assistant message with non-empty prose + ONLY echo recall_context call: prose MUST be preserved!
		{
			"index": uint64(3), "role": "assistant", "createdAt": "2026-12-18T00:00:03.000Z", "turnId": "t2",
			"content": "assistantprosekept",
			"toolCalls": []any{
				map[string]any{"id": "c_rc", "callRef": "r_rc", "name": "recall_context", "arguments": `{"query":"strippedargxyz"}`},
			},
		},
		{"index": uint64(4), "role": "tool", "callId": "c_rc", "callRef": "r_rc", "name": "recall_context", "createdAt": "2026-12-18T00:00:04.000Z", "content": "strippedreceiptuvw"},
	}
	baseIdx := make([]rtcontext.IndexedMessage, len(baseMsgs))
	for i, m := range baseMsgs {
		baseIdx[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: m}
	}
	baseView := &records.CompactionViewRecord{
		ViewID:                 "cv_adv",
		ConversationID:         "main",
		CoveredThroughSeq:      6,
		CoveredThroughMsgIndex: 4,
		Entries: []records.CompactionViewEntry{
			{
				Kind:          "compact",
				SummaryID:     "c_1",
				StartUnitID:   "u_1",
				EndUnitID:     "u_4",
				StartMsgIndex: 0,
				EndMsgIndex:   4,
				Summary:       "compacted adv",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
					{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 2},
					{UnitID: "u_4", StartMsgIndex: 3, EndMsgIndex: 4},
				},
			},
		},
	}

	assertBudgetTooSmall := func(name string, env rtcontext.RecallExecutionEnv, args rtcontext.RecallArgs) {
		t.Helper()
		_, _, err := rtcontext.ExecuteRecall(env, args)
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "invalid-arguments" || se.Details["reason"] != "budget-too-small" {
			t.Fatalf("%s: expected 400 budget-too-small, got %v", name, err)
		}
	}
	tinyEnv := rtcontext.RecallExecutionEnv{
		ConversationID: "main",
		RawMessages:    baseMsgs,
		Indexed:        baseIdx,
		CompactionView: baseView,
		BudgetBytes:    80,
	}
	idx0 := uint64(0)
	offEnd := len(baseMsgs[0]["content"].(string))
	assertBudgetTooSmall("SearchHitTiny", tinyEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "deadlock"})
	assertBudgetTooSmall("SearchNoMatchTiny", tinyEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "nonexistent"})
	assertBudgetTooSmall("SearchNoCompactTiny", rtcontext.RecallExecutionEnv{ConversationID: "main", RawMessages: baseMsgs, Indexed: baseIdx, BudgetBytes: 80}, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "deadlock"})
	assertBudgetTooSmall("RangeTiny", tinyEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeRange, StartUnitID: "u_1", EndUnitID: "u_1", Detail: rtcontext.RecallDetailCompact})
	assertBudgetTooSmall("SliceTiny", tinyEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSlice, MessageIndex: &idx0})
	assertBudgetTooSmall("SliceEOFTiny", tinyEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSlice, MessageIndex: &idx0, Offset: &offEnd})

	// Oversized MessageSlice checks offset bounds and budget-too-small.
	oversizePlan := rtcontext.RecallSlicePlan{
		MessageIndex:   1,
		Role:           "assistant",
		CallID:         "c_ov",
		CallRef:        "r_ov",
		Oversized:      true,
		OversizedBytes: 1_200_000,
		Offset:         intPtrV2(2_000_000),
	}
	if _, _, err := rtcontext.FinalizeRecallSlice(oversizePlan, "", 4_096); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 invalid-arguments for oversized offset > totalBytes, got %v", err)
	}
	oversizePlan.Offset = intPtrV2(128)
	if _, _, err := rtcontext.FinalizeRecallSlice(oversizePlan, "", 80); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected 400 budget-too-small for oversized receipt under 80 B, got %v", err)
	}
	ovMap, _, err := rtcontext.FinalizeRecallSlice(oversizePlan, "", 4_096)
	if err != nil || ovMap["mode"] != "message_slice" || ovMap["offset"] != 128 || ovMap["nextOffset"] != 128 || ovMap["oversized"] != true || ovMap["done"] != true {
		t.Fatalf("unexpected oversized slice payload: %#v err=%v", ovMap, err)
	}

	// 3. Anti-echo preserves non-empty assistant prose while stripping echo toolCalls & echo receipts.
	normalEnv := tinyEnv
	normalEnv.BudgetBytes = definitions.DefaultRecallMaxPageBytes
	proseRes, _, err := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "assistantprosekept"})
	if err != nil || proseRes["totalMatched"] != 1 {
		t.Fatalf("expected non-empty assistant prose preserved when all toolCalls are echo tools: %#v err=%v", proseRes, err)
	}
	if echoArgRes, _, _ := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "strippedargxyz"}); echoArgRes["totalMatched"] != 0 {
		t.Fatalf("echo recall_context arguments MUST be stripped: %#v", echoArgRes)
	}
	if echoRecRes, _, _ := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "strippedreceiptuvw"}); echoRecRes["totalMatched"] != 0 {
		t.Fatalf("echo recall_context receipt MUST be stripped: %#v", echoRecRes)
	}

	// 4. MessageSlice wire schema checks: mode=="message_slice", event on event msg, callId + isError on tool msg.
	idx1 := uint64(1)
	evSlice, _, err := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSlice, MessageIndex: &idx1})
	if err != nil || evSlice["mode"] != "message_slice" || evSlice["event"] != "route_handoff" {
		t.Fatalf("expected MessageSlice event message with mode=message_slice event=route_handoff, got %#v err=%v", evSlice, err)
	}
	idx2 := uint64(2)
	toolSlice, _, err := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSlice, MessageIndex: &idx2})
	if err != nil || toolSlice["mode"] != "message_slice" || toolSlice["callId"] != "call_err_1" || toolSlice["isError"] != true {
		t.Fatalf("expected MessageSlice tool message with callId & isError=true, got %#v err=%v", toolSlice, err)
	}

	// 5. Rewind stale-cursor scenarios: (a) watermark in trailing keep, (b) watermark in RawTail, (c) rewound branch re-compacted past watermark with different message lineage!
	lim1 := 1
	p1Res, _, err := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "deadlock", Limit: &lim1})
	if err != nil {
		t.Fatalf("Search page 1: %v", err)
	}
	validCur, _ := p1Res["nextCursor"].(string)
	if len(strings.Split(validCur, ".")) != 5 {
		t.Fatalf("expected 5-part cursor, got %q", validCur)
	}

	assertStaleCursor := func(name string, env rtcontext.RecallExecutionEnv) {
		t.Helper()
		_, _, err := rtcontext.ExecuteRecall(env, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "deadlock", Cursor: validCur})
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "invalid-arguments" || se.Details["field"] != "cursor" || se.Details["reason"] != "stale-cursor" {
			t.Fatalf("%s: expected 400 stale-cursor, got %v", name, err)
		}
	}

	// (a) Trailing `keep` covers watermark=4 while compact only covers 0..2!
	keepCoveringWM := &records.CompactionViewRecord{
		ViewID:                 "cv_keep_wm",
		ConversationID:         "main",
		CoveredThroughSeq:      6,
		CoveredThroughMsgIndex: 4,
		Entries: []records.CompactionViewEntry{
			{
				Kind: "compact", SummaryID: "c_1", StartUnitID: "u_1", EndUnitID: "u_3",
				StartMsgIndex: 0, EndMsgIndex: 2, Summary: "compact 0..2",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
					{UnitID: "u_3", StartMsgIndex: 2, EndMsgIndex: 2},
				},
			},
			{
				Kind: "keep", StartUnitID: "u_4", EndUnitID: "u_4",
				StartMsgIndex: 3, EndMsgIndex: 4,
				UnitRanges: []records.CompactionUnitRange{{UnitID: "u_4", StartMsgIndex: 3, EndMsgIndex: 4}},
			},
		},
	}
	assertStaleCursor("TrailingKeepCoversWatermark", rtcontext.RecallExecutionEnv{
		ConversationID: "main", RawMessages: baseMsgs, Indexed: baseIdx, CompactionView: keepCoveringWM, BudgetBytes: definitions.DefaultRecallMaxPageBytes,
	})

	// (b) Rewound before watermark + new RawTail messages reaching watermark=4!
	rawTailView := &records.CompactionViewRecord{
		ViewID:                 "cv_short",
		ConversationID:         "main",
		CoveredThroughSeq:      3,
		CoveredThroughMsgIndex: 1,
		Entries: []records.CompactionViewEntry{
			{
				Kind: "compact", SummaryID: "c_1", StartUnitID: "u_1", EndUnitID: "u_2",
				StartMsgIndex: 0, EndMsgIndex: 1, Summary: "compact 0..1",
				UnitRanges: []records.CompactionUnitRange{
					{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0},
					{UnitID: "u_2", StartMsgIndex: 1, EndMsgIndex: 1},
				},
			},
		},
	}
	assertStaleCursor("WatermarkInRawTail", rtcontext.RecallExecutionEnv{
		ConversationID: "main", RawMessages: baseMsgs, Indexed: baseIdx, CompactionView: rawTailView, BudgetBytes: definitions.DefaultRecallMaxPageBytes,
	})

	// (c) Rewound branch re-compacted past watermark=4 with DIFFERENT message at index 4 (different wmTag11)!
	divergedMsgs := slices.Clone(baseMsgs)
	divergedMsgs[4] = map[string]any{
		"index": uint64(4), "role": "assistant", "createdAt": "2026-12-18T01:00:00.000Z", "turnId": "t_branch2",
		"content": "completely different branch message at index 4",
	}
	divergedIdx := make([]rtcontext.IndexedMessage, len(divergedMsgs))
	for i, m := range divergedMsgs {
		divergedIdx[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 10), Message: m}
	}
	assertStaleCursor("RewoundRecompactedBranchDifferentLineage", rtcontext.RecallExecutionEnv{
		ConversationID: "main", RawMessages: divergedMsgs, Indexed: divergedIdx, CompactionView: baseView, BudgetBytes: definitions.DefaultRecallMaxPageBytes,
	})

	// (d) Valid cursor with rank > totalMatched -> 400 invalid-cursor!
	wmTag4 := rtcontext.ComputeWatermarkTag(baseMsgs[4])
	oobRankCur := rtcontext.EncodeRecallCursor("main", wmTag4, "deadlock", 4, 99)
	_, _, oobErr := rtcontext.ExecuteRecall(normalEnv, rtcontext.RecallArgs{Mode: rtcontext.RecallModeSearch, Query: "deadlock", Cursor: oobRankCur})
	if seOOB, ok := errors.AsServiceError(oobErr); !ok || seOOB.Code != "invalid-arguments" || seOOB.Details["reason"] != "invalid-cursor" {
		t.Fatalf("expected 400 invalid-cursor for rank > totalMatched, got %v", oobErr)
	}

	// 6. Multi-gen compaction c_2 absorbing [c_1 (u_1..u_5), u_6] persists leaf bounds StartUnitID="u_1", EndUnitID="u_6"!
	pad := strings.Repeat("verbose context entry for multi-gen compaction ", 20)
	mgRaw := make([]map[string]any, 6)
	mgIdx := make([]rtcontext.IndexedMessage, 6)
	for i := range 6 {
		role := "user"
		if i%2 == 1 {
			role = "assistant"
		}
		mgRaw[i] = map[string]any{"index": uint64(i), "role": role, "content": fmt.Sprintf("msg-%d %s", i, pad)}
		mgIdx[i] = rtcontext.IndexedMessage{Index: uint64(i), CommitSeq: uint64(i + 2), Message: mgRaw[i]}
	}
	g1Units := rtcontext.PartitionContextUnits(mgIdx[:5])
	mat1, err := rtcontext.MaterializeCompactionPlanWithContext(map[string]any{
		"spans": []any{
			map[string]any{"action": "compact", "startUnitId": "u_1", "endUnitId": "u_5", "summary": "Gen 1 summary.", "preservedRefs": nil},
		},
	}, g1Units, rtcontext.CompactionMaterializeOptions{ConversationID: "main", BranchID: "b1", RawMessages: mgRaw[:5]})
	if err != nil {
		t.Fatalf("Gen 1 materialize: %v", err)
	}
	g2Units, _, _ := rtcontext.BuildLogicalUnitsWithSpine(mgIdx, &mat1.View, definitions.DefaultRecallSpineMaxBytes)
	mat2, err := rtcontext.MaterializeCompactionPlanWithContext(map[string]any{
		"spans": []any{
			map[string]any{"action": "compact", "startUnitId": "c_1", "endUnitId": "u_6", "summary": "Gen 2 rolled up.", "preservedRefs": nil},
		},
	}, g2Units, rtcontext.CompactionMaterializeOptions{ConversationID: "main", BranchID: "b1", ParentView: &mat1.View, RawMessages: mgRaw})
	if err != nil {
		t.Fatalf("Gen 2 materialize: %v", err)
	}
	e2 := mat2.View.Entries[0]
	if e2.SummaryID != "c_2" || e2.StartUnitID != "u_1" || e2.EndUnitID != "u_6" ||
		len(e2.SummaryRanges) != 1 || e2.SummaryRanges[0].UnitID != "c_1" {
		t.Fatalf("Gen 2 entry leaf bounds mismatch: %+v", e2)
	}
	anchor2 := rtcontext.BuildCompactedContextAnchorEvent(e2, mgRaw, definitions.DefaultRecallSpineMaxBytes)
	if !strings.Contains(anchor2["content"].(string), `<compacted_context unit="c_2" units="u_1..u_6" messages="0..5" scope="replaced_history_only">`) {
		t.Fatalf("Gen 2 anchor missing leaf units=u_1..u_6 header:\n%s", anchor2["content"])
	}

	// 7. Missing event name in <unit_spine> defaults to "runtime_event".
	unnamedEvRaw := []map[string]any{
		{"index": uint64(0), "role": "event", "content": strings.Repeat("unnamed event body ", 80)},
	}
	unnamedAnchor := rtcontext.BuildCompactedContextAnchorEvent(records.CompactionViewEntry{
		Kind: "compact", SummaryID: "c_1", StartUnitID: "u_1", EndUnitID: "u_1",
		StartMsgIndex: 0, EndMsgIndex: 0, Summary: "short",
		UnitRanges: []records.CompactionUnitRange{{UnitID: "u_1", StartMsgIndex: 0, EndMsgIndex: 0}},
	}, unnamedEvRaw, definitions.DefaultRecallSpineMaxBytes)
	if !strings.Contains(unnamedAnchor["content"].(string), `u_1 [event:runtime_event]`) {
		t.Fatalf("expected missing event name defaulted to [event:runtime_event], got:\n%s", unnamedAnchor["content"])
	}
}
