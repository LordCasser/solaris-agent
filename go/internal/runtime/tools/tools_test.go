package tools

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"maps"
	"math"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/surface"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// ==================== Test Media Fixtures ====================

func makePNGBytes(width, height uint32, extraBytes int) []byte {
	buf := make([]byte, 24+extraBytes)
	copy(buf[0:8], []byte{0x89, 'P', 'N', 'G', '\r', '\n', 0x1a, '\n'})
	binary.BigEndian.PutUint32(buf[8:12], 13)
	copy(buf[12:16], []byte("IHDR"))
	binary.BigEndian.PutUint32(buf[16:20], width)
	binary.BigEndian.PutUint32(buf[20:24], height)
	return buf
}

func makeGIFBytes(version string, width, height uint16) []byte {
	buf := make([]byte, 14)
	copy(buf[0:6], []byte(version))
	binary.LittleEndian.PutUint16(buf[6:8], width)
	binary.LittleEndian.PutUint16(buf[8:10], height)
	return buf
}

func makeJPEGBytes(width, height uint16) []byte {
	var buf bytes.Buffer
	// SOI
	buf.Write([]byte{0xff, 0xd8})
	// APP0 dummy segment (length 6: 2 bytes len + 4 bytes body)
	buf.Write([]byte{0xff, 0xe0, 0x00, 0x06, 'J', 'F', 'I', 'F'})
	// SOF0 segment (length 11: 2 len + 1 precision + 2 height + 2 width + 4 tail)
	buf.Write([]byte{0xff, 0xc0, 0x00, 0x0b, 0x08})
	_ = binary.Write(&buf, binary.BigEndian, height)
	_ = binary.Write(&buf, binary.BigEndian, width)
	buf.Write([]byte{0x01, 0x01, 0x11, 0x00})
	// EOI
	buf.Write([]byte{0xff, 0xd9})
	return buf.Bytes()
}

func makeWebPVP8Bytes(width, height uint16) []byte {
	buf := make([]byte, 32)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8 ")
	buf[23] = 0x9d
	buf[24] = 0x01
	buf[25] = 0x2a
	binary.LittleEndian.PutUint16(buf[26:28], width&0x3fff)
	binary.LittleEndian.PutUint16(buf[28:30], height&0x3fff)
	return buf
}

func makeWebPVP8LBytes(width, height uint32) []byte {
	buf := make([]byte, 28)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8L")
	buf[20] = 0x2f
	w := width - 1
	h := height - 1
	buf[21] = byte(w & 0xff)
	buf[22] = byte(((w >> 8) & 0x3f) | ((h & 0x03) << 6))
	buf[23] = byte((h >> 2) & 0xff)
	buf[24] = byte((h >> 10) & 0x0f)
	return buf
}

func makeWebPVP8XBytes(width, height uint32) []byte {
	buf := make([]byte, 32)
	copy(buf[0:4], "RIFF")
	binary.LittleEndian.PutUint32(buf[4:8], uint32(len(buf)-8))
	copy(buf[8:12], "WEBP")
	copy(buf[12:16], "VP8X")
	w := width - 1
	h := height - 1
	buf[24] = byte(w & 0xff)
	buf[25] = byte((w >> 8) & 0xff)
	buf[26] = byte((w >> 16) & 0xff)
	buf[27] = byte(h & 0xff)
	buf[28] = byte((h >> 8) & 0xff)
	buf[29] = byte((h >> 16) & 0xff)
	return buf
}

// ==================== 1. Schema Validation & Caching Tests ====================

func TestSchemaValidationCachingAndJSONNumberFidelity(t *testing.T) {
	schemaA := map[string]any{
		"type":                 "object",
		"required":             []string{"count", "ratio"},
		"additionalProperties": false,
		"properties": map[string]any{
			"count": map[string]any{"type": "integer", "minimum": 0},
			"ratio": map[string]any{"type": "number"},
			"big":   map[string]any{"type": "integer", "minimum": json.Number("9007199254740993")},
			"items": map[string]any{
				"type":  "array",
				"items": map[string]any{"$ref": "#/$defs/item"},
			},
		},
		"$defs": map[string]any{
			"item": map[string]any{
				"type":     "object",
				"required": []any{"name"},
				"properties": map[string]any{
					"name": map[string]any{"type": "string", "minLength": 1},
				},
			},
		},
	}

	if err := ValidateSchemaDefinition(schemaA); err != nil {
		t.Fatalf("ValidateSchemaDefinition failed: %v", err)
	}

	// Compiled schema cache returns exact same pointer concurrently across goroutines.
	firstCompiled, err := CompileSchema(schemaA)
	if err != nil {
		t.Fatalf("CompileSchema failed: %v", err)
	}
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := CompileSchema(schemaA)
			if err != nil {
				t.Errorf("concurrent CompileSchema error: %v", err)
				return
			}
			if got != firstCompiled {
				t.Errorf("expected cached *jsonschema.Schema pointer hit")
			}
		}()
	}
	wg.Wait()

	// json.Number fidelity: exact integer vs fractional numbers above 2^53 boundary.
	validVal, err := util.DecodeStrictJSON([]byte(`{"count": 42, "ratio": 3.14, "big": 9007199254740993, "items": [{"name": "ok"}]}`))
	if err != nil {
		t.Fatalf("DecodeStrictJSON: %v", err)
	}
	if err := ValidateAgainstSchema(schemaA, validVal); err != nil {
		t.Fatalf("expected valid payload to pass, got: %v", err)
	}

	// Fractional number that float64 would round to an integer MUST fail type: integer!
	fracVal, _ := util.DecodeStrictJSON([]byte(`{"count": 9007199254740991.4, "ratio": 1.0}`))
	if err := ValidateAgainstSchema(schemaA, fracVal); err == nil {
		t.Fatalf("expected 9007199254740991.4 to fail integer validation")
	} else if !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected invalid-arguments, got %v", err)
	}

	// Exact integer comparison above 2^53: 9007199254740992 < 9007199254740993 MUST fail!
	belowMinBig, _ := util.DecodeStrictJSON([]byte(`{"count": 1, "ratio": 0.5, "big": 9007199254740992}`))
	if err := ValidateAgainstSchema(schemaA, belowMinBig); err == nil {
		t.Fatalf("expected 9007199254740992 < minimum 9007199254740993 to fail")
	}

	// Regular float64 fractional fails integer, passes number.
	if err := ValidateAgainstSchema(schemaA, map[string]any{"count": 1.5, "ratio": 2.5}); err == nil {
		t.Fatalf("expected 1.5 to fail integer validation")
	}

	// Adversarial exponent json.Number and NaN rejected cleanly.
	if err := ValidateAgainstSchema(schemaA, map[string]any{"count": json.Number("1e100000000"), "ratio": 1}); err == nil {
		t.Fatalf("expected huge exponent json.Number to be rejected")
	}
	if err := ValidateAgainstSchema(schemaA, map[string]any{"count": 1, "ratio": math.NaN()}); err == nil {
		t.Fatalf("expected NaN to be rejected")
	}

	// Nested $defs violation reports $-rooted field path.
	badItem, _ := util.DecodeStrictJSON([]byte(`{"count": 1, "ratio": 1, "items": [{"name": "ok"}, {"name": ""}]}`))
	if err := ValidateAgainstSchema(schemaA, badItem); err == nil {
		t.Fatalf("expected nested empty name to fail")
	} else if se, ok := errors.AsServiceError(err); !ok || se.Details["field"] != "$.items[1].name" {
		t.Fatalf("expected field $.items[1].name, got err=%v details=%v", err, se)
	}

	// Invalid schemas & external file:// $ref MUST be rejected (zero disk access).
	for _, bad := range []map[string]any{
		nil,
		{"type": "not-a-json-type"},
		{"type": "object", "properties": map[string]any{"x": map[string]any{"minimum": "bad"}}},
		{"$ref": "file:///etc/passwd"},
	} {
		if err := ValidateSchemaDefinition(bad); err == nil {
			t.Fatalf("expected invalid schema %v to fail", bad)
		} else if !errors.IsCode(err, "invalid-schema") {
			t.Fatalf("expected invalid-schema error code, got %v", err)
		}
	}
}

// ==================== 2. Arguments Persistence & BatchAdmit Budget Tests ====================

func TestPersistRawArgumentsNulBlowupAndVerification(t *testing.T) {
	dir := t.TempDir()

	// Inline <= 64 KiB stays inline without writing to disk.
	small := `{"path":"/tmp/a.txt"}`
	stored, rawBytes, ref, oversized, err := PersistRawArguments(dir, small)
	if err != nil {
		t.Fatalf("PersistRawArguments small: %v", err)
	}
	if stored != small || rawBytes != len(small) || ref != "" || oversized {
		t.Fatalf("unexpected small result: stored=%v rawBytes=%d ref=%q oversized=%v", stored, rawBytes, ref, oversized)
	}

	// 20 KiB of NUL bytes serializes to ~120 KiB (> 64 KiB) via \u0000 6x escape expansion and MUST offload!
	nuls := strings.Repeat("\x00", 20_000)
	stored, rawBytes, ref, oversized, err = PersistRawArguments(dir, nuls)
	if err != nil {
		t.Fatalf("PersistRawArguments nuls: %v", err)
	}
	if oversized || rawBytes != len(nuls) || !util.IsValidArtifactRef(ref) {
		t.Fatalf("expected offloaded non-oversized stub, got rawBytes=%d ref=%q oversized=%v", rawBytes, ref, oversized)
	}
	stubRef, stubBytes, ok := records.ParseOffloadStub(stored)
	if !ok || stubRef != ref || stubBytes <= InlineArgumentBytes {
		t.Fatalf("ParseOffloadStub failed: ok=%v stubRef=%q stubBytes=%d", ok, stubRef, stubBytes)
	}

	// Round-trip through ReadVerifiedArgumentsArtifact.
	restored, err := ReadVerifiedArgumentsArtifact(dir, ref)
	if err != nil {
		t.Fatalf("ReadVerifiedArgumentsArtifact: %v", err)
	}
	if restored != nuls {
		t.Fatalf("restored NUL payload mismatch: got len %d, want %d", len(restored), len(nuls))
	}

	// > 1 MiB marks oversized=true without writing an artifact file.
	huge := strings.Repeat("a", MaxArgumentBytes+1)
	stored, rawBytes, ref, oversized, err = PersistRawArguments(dir, huge)
	if err != nil {
		t.Fatalf("PersistRawArguments huge: %v", err)
	}
	if !oversized || stored != nil || ref != "" || rawBytes != len(huge) {
		t.Fatalf("expected oversized result with nil stored, got stored=%v ref=%q oversized=%v", stored, ref, oversized)
	}

	// Tampered artifact & symlink artifact MUST fail with 503 artifact-unavailable.
	artPath := filepath.Join(dir, ref+".json")
	if err := os.WriteFile(artPath, []byte(`{"raw":"tampered"}`), 0o644); err != nil {
		t.Fatalf("tamper write: %v", err)
	}
	if _, err := ReadVerifiedArgumentsArtifact(dir, ref); !errors.IsCode(err, "artifact-unavailable") {
		t.Fatalf("expected 503 artifact-unavailable on tampered artifact, got %v", err)
	}

	symRef := strings.Repeat("b", 64)
	realTarget := filepath.Join(dir, "real.json")
	_ = os.WriteFile(realTarget, []byte(`{"raw":"x"}`), 0o644)
	if err := os.Symlink(realTarget, filepath.Join(dir, symRef+".json")); err != nil {
		t.Fatalf("symlink: %v", err)
	}
	if _, err := ReadVerifiedArgumentsArtifact(dir, symRef); !errors.IsCode(err, "artifact-unavailable") {
		t.Fatalf("expected 503 artifact-unavailable on symlink artifact, got %v", err)
	}
}

func TestPersistPreparedAndResolvePreparedReference(t *testing.T) {
	dir := t.TempDir()
	fakeSHA := strings.Repeat("a", 64)

	// Genuine inline business objects must NOT touch disk.
	for _, inline := range []any{
		map[string]any{"artifactRef": fakeSHA, "bytes": 42},
		map[string]any{"artifactRef": fakeSHA, "bytes": InlineArgumentBytes},
		map[string]any{"artifactRef": fakeSHA, "bytes": 100_000, "extra": true},
		map[string]any{"artifactRef": strings.Repeat("A", 64), "bytes": 100_000},
	} {
		got, err := ResolvePreparedReference(dir, inline)
		if err != nil {
			t.Fatalf("ResolvePreparedReference inline %v: %v", inline, err)
		}
		if string(mustCanon(t, got)) != string(mustCanon(t, inline)) {
			t.Fatalf("inline mismatch: got %v want %v", got, inline)
		}
	}

	// Large prepared snapshot (> 64 KiB) offloads and round-trips.
	big := map[string]any{"payload": strings.Repeat("x", InlineArgumentBytes+100)}
	stub, err := PersistPreparedArguments(dir, big)
	if err != nil {
		t.Fatalf("PersistPreparedArguments: %v", err)
	}
	if _, _, ok := records.ParseOffloadStub(stub); !ok {
		t.Fatalf("expected valid offload stub, got %v", stub)
	}
	resolved, err := ResolvePreparedReference(dir, stub)
	if err != nil {
		t.Fatalf("ResolvePreparedReference big: %v", err)
	}
	if string(mustCanon(t, resolved)) != string(mustCanon(t, big)) {
		t.Fatalf("resolved big prepared mismatch")
	}
}

func TestSelectMessageToolArgumentsAndSummaries(t *testing.T) {
	// 1. Single 16 KiB and 200 KiB calls stay 100% verbatim.
	arg16K := `{"path":"/a.go","body":"` + strings.Repeat("x", 16*1024) + `"}`
	arg200K := `{"path":"/b.go","body":"` + strings.Repeat("y", 200*1024) + `"}`

	res16 := SelectMessageToolArguments([]IncomingToolCall{{RawArguments: arg16K}}, 4_096)
	if len(res16) != 1 || res16[0] != arg16K {
		t.Fatalf("expected 16 KiB call verbatim")
	}
	res200 := SelectMessageToolArguments([]IncomingToolCall{{RawArguments: arg200K}}, 4_096)
	if len(res200) != 1 || res200[0] != arg200K {
		t.Fatalf("expected 200 KiB call verbatim")
	}

	// 2. 10 x 55 KiB batch (550 KiB > 384 KiB budget): preserves smaller calls verbatim and
	// degrades overflow calls to deterministic Tier-1 summaries (<= 8,192 B each), total < 1 MiB.
	calls := make([]IncomingToolCall, 10)
	fakeRef := strings.Repeat("c", 64)
	for i := range 10 {
		calls[i] = IncomingToolCall{
			RawArguments: `{"z_flag":true,"file_path":"/tmp/f.c","_totalBytes":999,"a_mode":"write","content":"` +
				strings.Repeat("z", 55*1024+i*100) + `"}`,
			ArtifactRef: fakeRef,
		}
	}
	selected := SelectMessageToolArguments(calls, 8_192)
	if len(selected) != 10 {
		t.Fatalf("expected 10 outputs, got %d", len(selected))
	}
	totalSelectedBytes := 0
	verbatimCount := 0
	summarizedCount := 0
	for i, s := range selected {
		ser := util.SerializedInnerJSONBytes(s)
		totalSelectedBytes += ser
		if s == calls[i].RawArguments {
			verbatimCount++
			continue
		}
		summarizedCount++
		if ser > MaxSummaryBytes {
			t.Fatalf("summary[%d] exceeded MaxSummaryBytes: %d > %d", i, ser, MaxSummaryBytes)
		}
		parsed, err := util.DecodeStrictJSON([]byte(s))
		if err != nil {
			t.Fatalf("summary[%d] invalid JSON: %v", i, err)
		}
		obj := parsed.(map[string]any)
		if obj["a_mode"] != "write" || obj["file_path"] != "/tmp/f.c" || obj["z_flag"] != true {
			t.Fatalf("expected short top-level scalars preserved, got %v", obj)
		}
		if obj["_argumentsTruncated"] != true || obj["_artifactRef"] != fakeRef {
			t.Fatalf("missing truncation metadata: %v", obj)
		}
		omitted, ok := obj["_omittedFields"].([]any)
		if !ok || len(omitted) != 2 || omitted[0] != "_totalBytes" || omitted[1] != "content" {
			t.Fatalf("expected sorted _omittedFields [_totalBytes, content], got %v", obj["_omittedFields"])
		}
	}
	if verbatimCount == 0 || summarizedCount == 0 {
		t.Fatalf("expected mix of verbatim (%d) and summarized (%d) in 10x55KiB batch", verbatimCount, summarizedCount)
	}
	if totalSelectedBytes > BatchMessageArgumentsBudgetBytes || totalSelectedBytes+8_192 >= MaxArgumentBytes {
		t.Fatalf("Commit 1 row budget violated: totalSelected=%d", totalSelectedBytes)
	}

	// 3. > 2 MiB uniform handling: NEVER mislabeled as _invalidJsonArguments.
	hugeValid := `{"content":"` + strings.Repeat("a", HardOversizedRawBytes+10) + `"}`
	hugeSummary := SummarizeToolArguments(hugeValid, true, "")
	hugeObj := mustDecodeObj(t, hugeSummary)
	if hugeObj["_argumentsOversized"] != true {
		t.Fatalf("expected _argumentsOversized=true, got %v", hugeObj)
	}
	if _, hasInvalid := hugeObj["_invalidJsonArguments"]; hasInvalid {
		t.Fatalf("> 2 MiB must NOT be mislabeled as _invalidJsonArguments: %v", hugeObj)
	}

	// 4. Invalid JSON & non-object JSON summaries.
	badSummary := SummarizeToolArguments(`{"x": NaN, "y": "abc`, true, "")
	badObj := mustDecodeObj(t, badSummary)
	if badObj["_invalidJsonArguments"] != true || badObj["_argumentsOversized"] != true {
		t.Fatalf("expected invalid + oversized flags, got %v", badObj)
	}
	if util.SerializedInnerJSONBytes(badObj["_preview"].(string)) > MaxPreviewBytes {
		t.Fatalf("preview exceeded MaxPreviewBytes")
	}

	nonObjSummary := SummarizeToolArguments(`[1,2,3]`, false, fakeRef)
	nonObj := mustDecodeObj(t, nonObjSummary)
	if nonObj["_nonObject"] != true || nonObj["_argumentsTruncated"] != true || nonObj["_artifactRef"] != fakeRef {
		t.Fatalf("unexpected non-object summary: %v", nonObj)
	}

	// 5. Tight Commit 1 overhead forces Tier-2 minimal skeleton guaranteeing row < 1 MiB.
	manyCalls := make([]IncomingToolCall, 40)
	for i := range manyCalls {
		manyCalls[i] = IncomingToolCall{
			RawArguments: `{"file_path":"/tmp/x","content":"` + strings.Repeat("q", 300_000) + `"}`,
			ArtifactRef:  fakeRef,
		}
	}
	tightOverhead := BatchAdmitRowCapBytes - 10_000
	tightOut := SelectMessageToolArguments(manyCalls, tightOverhead)
	tightSum := 0
	for _, s := range tightOut {
		tightSum += util.SerializedInnerJSONBytes(s)
		obj := mustDecodeObj(t, s)
		if obj["_argumentsTruncated"] != true {
			t.Fatalf("expected Tier-2 truncated skeleton, got %v", obj)
		}
	}
	if tightOverhead+tightSum >= MaxArgumentBytes {
		t.Fatalf("Commit 1 row >= 1 MiB: overhead=%d args=%d", tightOverhead, tightSum)
	}
}

// ==================== 3. Evidence, ProducerRef & EncodeArtifactPage Tests ====================

func TestProducerRefEvidenceAndArtifactPaging(t *testing.T) {
	dir := t.TempDir()

	// ProducerRef deterministic format: "p1." + SHA256("p1\0" + sid + "\0" + callRef + "\0" + kind).
	p1 := ProducerRef("sess-1", "call-1", "projection")
	wantP1 := "p1." + util.SHA256Hex([]byte("p1\x00sess-1\x00call-1\x00projection"))
	if p1 != wantP1 || !util.IsValidContinuationRef(p1) {
		t.Fatalf("ProducerRef mismatch: got %q want %q", p1, wantP1)
	}
	if p1 == ProducerRef("sess-1", "call-1", "evidence") || p1 == ProducerRef("sess-1", "call-2", "projection") {
		t.Fatalf("ProducerRef must distinguish kind and callRef")
	}

	// StoreEvidence inline (<= 8 KiB) vs offloaded (> 8 KiB).
	evSmall, err := StoreEvidence(dir, "sess-1", "call-1", map[string]any{"ok": true})
	if err != nil {
		t.Fatalf("StoreEvidence small: %v", err)
	}
	if evSmall.ArtifactRef != "" || evSmall.Value == nil {
		t.Fatalf("expected inline evidence, got %+v", evSmall)
	}
	evBigVal := map[string]any{"data": strings.Repeat("v", InlineEvidenceBytes+500)}
	evBig, err := StoreEvidence(dir, "sess-1", "call-2", evBigVal)
	if err != nil {
		t.Fatalf("StoreEvidence big: %v", err)
	}
	if !util.IsValidArtifactRef(evBig.ArtifactRef) || evBig.Value != nil {
		t.Fatalf("expected offloaded evidence, got %+v", evBig)
	}
	loadedBig, err := LoadEvidenceValue(dir, &evBig)
	if err != nil {
		t.Fatalf("LoadEvidenceValue big: %v", err)
	}
	if string(mustCanon(t, loadedBig)) != string(mustCanon(t, evBigVal)) {
		t.Fatalf("loaded evidence mismatch")
	}

	// AddressDisplay writes raw un-re-JSON-encoded UTF-8 bytes and returns p1 ref.
	pattern := "\"\\\n\x00中文测试"
	var fullBuf strings.Builder
	for fullBuf.Len() < 20_000 {
		fullBuf.WriteString(pattern)
	}
	fullText := fullBuf.String()
	ref, digest, totalBytes, err := AddressDisplay(dir, "sess-1", "call-3", fullText)
	if err != nil {
		t.Fatalf("AddressDisplay: %v", err)
	}
	if ref != ProducerRef("sess-1", "call-3", "projection") || totalBytes != len(fullText) {
		t.Fatalf("unexpected AddressDisplay: ref=%q total=%d", ref, totalBytes)
	}
	diskBytes, err := os.ReadFile(filepath.Join(dir, digest+".json"))
	if err != nil || string(diskBytes) != fullText {
		t.Fatalf("expected raw UTF-8 on disk without re-JSON-encoding")
	}

	// Count files before paging to verify zero secondary artifact creation!
	beforeEntries, _ := os.ReadDir(dir)

	// EncodeArtifactPage binary search cap under heavy escapes + CJK, clamping limit > maxJSONBytes.
	capBytes := 8_192
	offset := 0
	var reconstructed strings.Builder
	pages := 0
	for {
		pageJSON, err := EncodeArtifactPage(ref, fullText, offset, capBytes*4, capBytes)
		if err != nil {
			t.Fatalf("EncodeArtifactPage offset=%d: %v", offset, err)
		}
		if ser := util.SerializedInnerJSONBytes(pageJSON); ser > capBytes {
			t.Fatalf("page %d serialized_inner_json_bytes=%d > cap=%d", pages, ser, capBytes)
		}
		var page ArtifactPage
		if err := json.Unmarshal([]byte(pageJSON), &page); err != nil {
			t.Fatalf("unmarshal page: %v", err)
		}
		if page.TotalBytes != len(fullText) || page.ArtifactRef != ref {
			t.Fatalf("bad page header: %+v", page)
		}
		if !page.Done && page.NextOffset <= offset {
			t.Fatalf("pagination stalled at offset %d", offset)
		}
		reconstructed.WriteString(page.Text)
		offset = page.NextOffset
		pages++
		if page.Done {
			break
		}
		if pages > 200 {
			t.Fatalf("infinite pagination guard triggered")
		}
	}
	if reconstructed.String() != fullText {
		t.Fatalf("reconstructed text mismatch: len=%d want=%d", reconstructed.Len(), len(fullText))
	}

	afterEntries, _ := os.ReadDir(dir)
	if len(afterEntries) != len(beforeEntries) {
		t.Fatalf("EncodeArtifactPage must not create secondary artifacts")
	}

	// Multibyte advancement when limit < rune width & mid-rune offset alignment.
	mbText := "中文A"
	pFirst, err := EncodeArtifactPage(ref, mbText, 0, 1, definitions.DefaultFallbackToolOutputBytes)
	if err != nil {
		t.Fatalf("EncodeArtifactPage multibyte limit=1: %v", err)
	}
	var pf ArtifactPage
	_ = json.Unmarshal([]byte(pFirst), &pf)
	if pf.Text != "中" || pf.NextOffset != 3 || pf.Done {
		t.Fatalf("expected full rune '中', got %+v", pf)
	}

	pMid, err := EncodeArtifactPage(ref, mbText, 1, 2, definitions.DefaultFallbackToolOutputBytes)
	if err != nil {
		t.Fatalf("EncodeArtifactPage mid-rune offset=1: %v", err)
	}
	var pm ArtifactPage
	_ = json.Unmarshal([]byte(pMid), &pm)
	if pm.Text != "文" || pm.NextOffset != 6 || pm.Done {
		t.Fatalf("expected forward-aligned rune '文', got %+v", pm)
	}

	// EOF read & out-of-range offset error.
	eofJSON, err := EncodeArtifactPage(ref, mbText, len(mbText), 100, 1024)
	if err != nil {
		t.Fatalf("EncodeArtifactPage EOF: %v", err)
	}
	var pe ArtifactPage
	_ = json.Unmarshal([]byte(eofJSON), &pe)
	if pe.Text != "" || pe.NextOffset != len(mbText) || !pe.Done {
		t.Fatalf("unexpected EOF page: %+v", pe)
	}
	if _, err := EncodeArtifactPage(ref, mbText, len(mbText)+1, 10, 1024); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected invalid-arguments for offset > totalBytes, got %v", err)
	}
}

func TestReadArtifactSliceJournalAccessScoping(t *testing.T) {
	base := t.TempDir()
	journalPath := filepath.Join(base, "journal.jsonl")
	artifactsDir := filepath.Join(base, "artifacts")
	indexDir := filepath.Join(base, "index")

	j, err := storage.OpenJournal(journalPath, storage.JournalOpenOptions{
		ArtifactsDir: artifactsDir,
		IndexDir:     indexDir,
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}

	body := "hello artifact payload\n" + strings.Repeat("line\n", 100)
	p1, digest, totalBytes, err := AddressDisplay(artifactsDir, "sess-1", "call-prod", body)
	if err != nil {
		t.Fatalf("AddressDisplay: %v", err)
	}

	if _, err := j.Append([]storage.Change{
		{ID: records.SessionMetaKey, Value: map[string]any{
			"sessionId":          "sess-1",
			"schemaVersion":      records.SessionSchemaVersion,
			"rootConversationId": "main",
			"createdAt":          "2026-01-01T00:00:00Z",
		}},
		{ID: records.CallKey("call-prod"), Value: map[string]any{
			"callRef":        "call-prod",
			"conversationId": "main",
			"name":           "dump",
			"status":         "succeeded",
			"continuation": map[string]any{
				"p1":     p1,
				"kind":   "projection",
				"bytes":  totalBytes,
				"digest": digest,
			},
			"turnId":    "t1",
			"requestId": "r1",
		}},
		{ID: records.InboxKey("child-authorized", "msg-1"), Value: map[string]any{
			"messageId":        "msg-1",
			"toConversationId": "child-authorized",
			"status":           "delivered",
			"artifactRefs":     []any{p1},
			"createdAt":        "2026-01-01T00:00:01Z",
		}},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	// Producer conversation succeeds.
	pageJSON, err := ReadArtifactSlice(j, artifactsDir, "main", p1, 0, nil, nil)
	if err != nil {
		t.Fatalf("ReadArtifactSlice producer: %v", err)
	}
	var page ArtifactPage
	_ = json.Unmarshal([]byte(pageJSON), &page)
	if page.Text != body || !page.Done {
		t.Fatalf("unexpected page: %+v", page)
	}

	// Authorized delivered-inbox recipient succeeds.
	if _, err := ReadArtifactSlice(j, artifactsDir, "child-authorized", p1, 0, nil, nil); err != nil {
		t.Fatalf("ReadArtifactSlice authorized recipient: %v", err)
	}

	// Unauthorized sibling gets 404 artifact-not-found.
	if _, err := ReadArtifactSlice(j, artifactsDir, "child-stranger", p1, 0, nil, nil); !errors.IsCode(err, "artifact-not-found") {
		t.Fatalf("expected 404 artifact-not-found for unauthorized caller, got %v", err)
	}

	// ConversationHasArtifactAccessSources reflects own and transferred artifacts.
	hasTransMain, hasOwnMain := ConversationHasArtifactAccessSources(j, "main")
	if hasTransMain || !hasOwnMain {
		t.Fatalf("main expected (false, true), got (%v, %v)", hasTransMain, hasOwnMain)
	}
	hasTransAuth, hasOwnAuth := ConversationHasArtifactAccessSources(j, "child-authorized")
	if !hasTransAuth || hasOwnAuth {
		t.Fatalf("child-authorized expected (true, false), got (%v, %v)", hasTransAuth, hasOwnAuth)
	}
}

// ==================== 4. Multimodal Image Artifact Tests ====================

func TestImageArtifactMagicDimensionsPersistenceAndLimits(t *testing.T) {
	dir := t.TempDir()

	cases := []struct {
		name      string
		mediaType string
		raw       []byte
		wantW     int
		wantH     int
	}{
		{"png", "image/png", makePNGBytes(640, 480, 0), 640, 480},
		{"gif87a", "image/gif", makeGIFBytes("GIF87a", 320, 200), 320, 200},
		{"gif89a", "image/gif", makeGIFBytes("GIF89a", 128, 64), 128, 64},
		{"jpeg", "image/jpeg", makeJPEGBytes(1024, 768), 1024, 768},
		{"webp-vp8", "image/webp", makeWebPVP8Bytes(512, 384), 512, 384},
		{"webp-vp8l", "image/webp", makeWebPVP8LBytes(800, 600), 800, 600},
		{"webp-vp8x", "image/webp", makeWebPVP8XBytes(1920, 1080), 1920, 1080},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			part := definitions.ImagePart(tc.mediaType, base64.StdEncoding.EncodeToString(tc.raw))
			stored, err := PersistImagePart(dir, part)
			if err != nil {
				t.Fatalf("PersistImagePart(%s): %v", tc.name, err)
			}
			if stored.Width != tc.wantW || stored.Height != tc.wantH {
				t.Fatalf("dimensions got (%d,%d), want (%d,%d)", stored.Width, stored.Height, tc.wantW, tc.wantH)
			}
			if stored.ArtifactRef != "" || stored.Data == "" || !util.IsValidArtifactRef(stored.SHA256) {
				t.Fatalf("small %s image should stay inline, got %+v", tc.name, stored)
			}
		})
	}

	// > 8 KiB image offloads atomically to <sha256>.bin and round-trips via LoadStoredImageBase64.
	largePNG := makePNGBytes(1200, 900, InlineImageBytes+256)
	storedLarge, err := PersistImagePart(dir, definitions.ImagePart("image/png", base64.StdEncoding.EncodeToString(largePNG)))
	if err != nil {
		t.Fatalf("PersistImagePart large: %v", err)
	}
	if !util.IsValidArtifactRef(storedLarge.ArtifactRef) || storedLarge.Data != "" || storedLarge.Width != 1200 || storedLarge.Height != 900 {
		t.Fatalf("expected offloaded image part, got %+v", storedLarge)
	}
	hydratedB64, err := LoadStoredImageBase64(dir, storedLarge)
	if err != nil {
		t.Fatalf("LoadStoredImageBase64: %v", err)
	}
	if hydratedB64 != base64.StdEncoding.EncodeToString(largePNG) {
		t.Fatalf("hydrated base64 mismatch")
	}

	// Rejections -> 400 invalid-image.
	badParts := []struct {
		name string
		part definitions.ContentPart
	}{
		{"mime-mismatch", definitions.ImagePart("image/jpeg", base64.StdEncoding.EncodeToString(makePNGBytes(10, 10, 0)))},
		{"zero-dim-png", definitions.ImagePart("image/png", base64.StdEncoding.EncodeToString(makePNGBytes(0, 10, 0)))},
		{"corrupt-b64", definitions.ImagePart("image/png", "not!valid!base64===")},
		{"data-uri", definitions.ImagePart("image/png", "data:image/png;base64,"+base64.StdEncoding.EncodeToString(makePNGBytes(1, 1, 0)))},
		{"http-url", definitions.ImagePart("image/png", "https://example.com/a.png")},
		{"unsupported-mime", definitions.ImagePart("image/svg+xml", base64.StdEncoding.EncodeToString([]byte("<svg/>")))},
		{"oversize-20mib", definitions.ImagePart("image/png", base64.StdEncoding.EncodeToString(makePNGBytes(10, 10, MaxImageBytes)))},
	}
	for _, bp := range badParts {
		if _, err := PersistImagePart(dir, bp.part); !errors.IsCode(err, "invalid-image") {
			t.Fatalf("%s: expected 400 invalid-image, got %v", bp.name, err)
		}
	}

	// ValidateImagePartJSON rejects alias/extra keys.
	if _, err := ValidateImagePartJSON(map[string]any{
		"type":      "image",
		"mediaType": "image/png",
		"data":      base64.StdEncoding.EncodeToString(makePNGBytes(4, 4, 0)),
		"url":       "https://evil.example/x.png",
	}); !errors.IsCode(err, "invalid-image") {
		t.Fatalf("expected invalid-image for extra url key, got %v", err)
	}

	// Placeholder and modality check.
	ph := OmittedImagePlaceholder(storedLarge)
	if !strings.Contains(ph, "image/png") || !strings.Contains(ph, storedLarge.ArtifactRef[:12]) {
		t.Fatalf("unexpected placeholder: %q", ph)
	}
	if !ModelSupportsImage(map[string]any{"inputModalities": []any{"text", "image"}}) {
		t.Fatalf("expected ModelSupportsImage true")
	}
	if ModelSupportsImage(map[string]any{"inputModalities": []any{"text"}}) {
		t.Fatalf("expected ModelSupportsImage false")
	}
}

// ==================== 5. Projection & Bounded Error Receipt Tests ====================

func TestProjectToolResultDynamicLimitAndToModelPartsHalfBudget(t *testing.T) {
	dir := t.TempDir()

	// Dynamic 10% limit from 128k context window = 51,200 B.
	limit10Pct := definitions.ResolveSingleToolOutputLimit(128_000, nil)
	if limit10Pct != 51_200 {
		t.Fatalf("expected 51200, got %d", limit10Pct)
	}

	// Huge default string projection offloads via AddressDisplay with `"limit": effectiveLimit` and p1 ref.
	bigText := strings.Repeat("line \"quoted\" 中文\n", 4_000) // > 70 KiB > 51,200 B
	proj, err := ProjectToolResult(nil, bigText, limit10Pct, dir, "sess-1", "call-dyn")
	if err != nil {
		t.Fatalf("ProjectToolResult bigText: %v", err)
	}
	if proj.Continuation == nil || proj.Continuation.P1 != ProducerRef("sess-1", "call-dyn", "evidence") {
		t.Fatalf("expected evidence p1 continuation, got %+v", proj.Continuation)
	}
	if util.SerializedInnerJSONBytes(proj.Content) > limit10Pct {
		t.Fatalf("projected content exceeded effectiveLimit: %d > %d", util.SerializedInnerJSONBytes(proj.Content), limit10Pct)
	}
	env := mustDecodeObj(t, proj.Content)
	if env["truncated"] != true || env["artifactRef"] != proj.Continuation.P1 {
		t.Fatalf("unexpected truncation envelope: %v", env)
	}
	hint, _ := env["hint"].(string)
	if !strings.Contains(hint, `"limit":51200`) {
		t.Fatalf("expected hint with dynamic limit 51200, got %q", hint)
	}

	// Reconstruct full text from preview + EncodeArtifactPage!
	rawDisk, err := os.ReadFile(filepath.Join(dir, proj.Continuation.Digest+".json"))
	if err != nil {
		t.Fatalf("read offloaded display: %v", err)
	}
	var rebuilt strings.Builder
	previewStr := env["preview"].(string)
	rebuilt.WriteString(previewStr)
	off := len(previewStr)
	for {
		pJSON, err := EncodeArtifactPage(proj.Continuation.P1, string(rawDisk), off, limit10Pct, limit10Pct)
		if err != nil {
			t.Fatalf("EncodeArtifactPage: %v", err)
		}
		var page ArtifactPage
		_ = json.Unmarshal([]byte(pJSON), &page)
		rebuilt.WriteString(page.Text)
		off = page.NextOffset
		if page.Done {
			break
		}
	}
	if rebuilt.String() != bigText {
		t.Fatalf("reconstructed projection mismatch")
	}

	// ToModelParts with images halves text budget to max(1024, effectiveLimit/2) while keeping
	// all images in order and advertising full effectiveLimit in the continuation hint!
	imgBytes := makePNGBytes(64, 64, InlineImageBytes+128)
	imgB64 := base64.StdEncoding.EncodeToString(imgBytes)
	effLimit := 8_192
	halfLimit := effLimit / 2 // 4,096
	mmTool := &definitions.ToolDefinition{
		Name: "screenshot",
		ToModelParts: func(evidence any) []definitions.ContentPart {
			return []definitions.ContentPart{
				definitions.TextPart(strings.Repeat("alpha-", 1_000)), // 6,000 B (> 4,096, < 8,192!)
				definitions.ImagePart("image/png", imgB64),
			}
		},
	}
	mmProj, err := ProjectToolResult(mmTool, map[string]any{"ok": true}, effLimit, dir, "sess-1", "call-mm")
	if err != nil {
		t.Fatalf("ProjectToolResult ToModelParts: %v", err)
	}
	if mmProj.Continuation == nil || mmProj.Continuation.Kind != "projection" {
		t.Fatalf("expected projection continuation under half-budget, got %+v", mmProj.Continuation)
	}
	if ser := util.SerializedInnerJSONBytes(mmProj.Content); ser > halfLimit {
		t.Fatalf("ToModelParts text content exceeded halved budget: %d > %d", ser, halfLimit)
	}
	mmEnv := mustDecodeObj(t, mmProj.Content)
	if !strings.Contains(mmEnv["hint"].(string), `"limit":8192`) {
		t.Fatalf("expected full effectiveLimit 8192 in hint, got %q", mmEnv["hint"])
	}
	if len(mmProj.Parts) != 2 || mmProj.Parts[0].Type != "text" || mmProj.Parts[1].Type != "image" {
		t.Fatalf("expected [text, image] preserved parts, got %+v", mmProj.Parts)
	}
	if !util.IsValidArtifactRef(mmProj.Parts[1].ArtifactRef) || mmProj.Parts[1].Width != 64 || mmProj.Parts[1].Height != 64 {
		t.Fatalf("expected offloaded image part with dimensions, got %+v", mmProj.Parts[1])
	}
}

func TestFormatSkillOverflowReceiptBoundsExtremeMetadata(t *testing.T) {
	dir := t.TempDir()
	capBytes := 8_192
	resources := make([]definitions.SkillResourceEntry, 128)
	for i := range 128 {
		resources[i] = definitions.SkillResourceEntry{
			Path:  "references/deep-doc-asset-" + strings.Repeat("a", 40) + ".md",
			Kind:  definitions.SkillResourceReference,
			Bytes: 256,
		}
	}
	body := strings.Repeat("🚀 Skill body \"quoted\" & 中文内容\n", 1_000)
	skill := &surface.NormalizedSkill{
		ID:            "domain/extreme",
		Name:          strings.Repeat("🔥", 2_500),
		Description:   strings.Repeat("😀中文\"\\\n", 1_000),
		Compatibility: strings.Repeat("\"\\\ncompat; ", 600),
		Body:          body,
		Resources:     resources,
	}
	receipt, previewVal, cont, err := FormatSkillOverflowReceipt(skill, body, "sess-1", "call-skill", dir, capBytes)
	if err != nil {
		t.Fatalf("FormatSkillOverflowReceipt: %v", err)
	}
	if ser := util.SerializedInnerJSONBytes(receipt); ser > capBytes {
		t.Fatalf("skill overflow receipt exceeded cap: %d > %d", ser, capBytes)
	}
	if previewVal["truncated"] != true || previewVal["resourcesTruncated"] != true {
		t.Fatalf("expected truncated & resourcesTruncated flags: %v", previewVal)
	}
	if previewStr := previewVal["preview"].(string); len(previewStr) < 256 {
		t.Fatalf("expected preserved preview budget >= 256 B, got %d", len(previewStr))
	}
	if !util.IsValidContinuationRef(cont.P1) {
		t.Fatalf("expected valid p1 continuation, got %+v", cont)
	}
}

func TestBoundedErrorReceiptAndCollaborationErrors(t *testing.T) {
	// 1. Fast path caps code <= 256 serialized UTF-8 bytes even when total < 8 KiB.
	details := map[string]any{
		"conversationId": "child-1",
		"retention":      "ephemeral",
		"canAsk":         true,
	}
	hugeCode := strings.Repeat(`c"\`, 120)
	codeOutcome := BoundedErrorReceiptAndRecord(hugeCode, "short", details, definitions.ErrorContentMaxBytes)
	if util.SerializedInnerJSONBytes(codeOutcome.Content) > definitions.ErrorContentMaxBytes {
		t.Fatalf("codeOutcome exceeded ErrorContentMaxBytes")
	}
	if util.SerializedInnerJSONBytes(codeOutcome.Error["code"].(string)) > MaxErrorCodeSerializedBytes {
		t.Fatalf("code exceeded 256 serialized bytes: %d", util.SerializedInnerJSONBytes(codeOutcome.Error["code"].(string)))
	}
	if codeOutcome.Error["details"] == nil {
		t.Fatalf("expected details preserved")
	}

	// 2. Oversized message + small details -> truncates message via UTF-8 binary search BEFORE dropping details!
	hugeMsg := strings.Repeat("中文\"\\\x00", 4_000)
	truncOutcome := BoundedErrorReceiptAndRecord("target-closed", hugeMsg, details, definitions.ErrorContentMaxBytes)
	if ser := util.SerializedInnerJSONBytes(truncOutcome.Content); ser > definitions.ErrorContentMaxBytes {
		t.Fatalf("truncOutcome exceeded 8192 B: %d", ser)
	}
	parsed := mustDecodeObj(t, truncOutcome.Content)
	errObj := parsed["error"].(map[string]any)
	if errObj["details"] == nil {
		t.Fatalf("structured details MUST survive oversized message truncation")
	}
	if msgStr, _ := errObj["message"].(string); !strings.HasSuffix(msgStr, "...") {
		t.Fatalf("expected truncated message ending with '...', got %q", msgStr)
	}

	// 3. Oversized details alone (> 8 KiB) -> drops details and bounds message <= 8,192 B.
	hugeDetails := map[string]any{"blob": strings.Repeat("\x00\"\\", 3_000)}
	dropOutcome := BoundedErrorReceiptAndRecord("resolve-failed", strings.Repeat("x", 12_000), hugeDetails, definitions.ErrorContentMaxBytes)
	if ser := util.SerializedInnerJSONBytes(dropOutcome.Content); ser > definitions.ErrorContentMaxBytes {
		t.Fatalf("dropOutcome exceeded 8192 B: %d", ser)
	}
	if _, hasDetails := dropOutcome.Error["details"]; hasDetails {
		t.Fatalf("oversized details should be dropped when exceeding budget")
	}
	if !strings.HasSuffix(dropOutcome.Error["message"].(string), "...") {
		t.Fatalf("expected bounded message with '...'")
	}

	// 4. ErrorContent convenience wrapper stays bounded.
	ec := ErrorContent("tool-error", hugeMsg, nil)
	if util.SerializedInnerJSONBytes(ec) > definitions.ErrorContentMaxBytes {
		t.Fatalf("ErrorContent exceeded 8192 B")
	}

	// 5. CollaborationErrorReceipt: !canSpawn NEVER recommends conversation_spawn, and target-closed
	// strictly carries { conversationId, retention, canAsk: true, closedAt? } with ZERO details.hint!
	dirtyDetails := map[string]any{
		"conversationId": "child-eph",
		"retention":      "ephemeral",
		"canAsk":         false, // MUST be forced true
		"closedAt":       "2026-01-01T00:00:00Z",
		"hint":           "Do not leak this hint!",
		"extra":          "strip-me",
	}
	noSpawn := CollaborationErrorReceipt("target-closed", "", dirtyDetails, false)
	noSpawnMsg := noSpawn.Error["message"].(string)
	if strings.Contains(noSpawnMsg, "conversation_spawn") {
		t.Fatalf("!canSpawn must NEVER recommend conversation_spawn: %q", noSpawnMsg)
	}
	if !strings.Contains(noSpawnMsg, "conversation_ask") {
		t.Fatalf("expected conversation_ask guidance: %q", noSpawnMsg)
	}
	noSpawnDet := noSpawn.Error["details"].(map[string]any)
	if _, hasHint := noSpawnDet["hint"]; hasHint {
		t.Fatalf("target-closed must NEVER carry details.hint: %v", noSpawnDet)
	}
	if _, hasExtra := noSpawnDet["extra"]; hasExtra {
		t.Fatalf("target-closed must strip unknown keys: %v", noSpawnDet)
	}
	if noSpawnDet["conversationId"] != "child-eph" || noSpawnDet["retention"] != "ephemeral" ||
		noSpawnDet["canAsk"] != true || noSpawnDet["closedAt"] != "2026-01-01T00:00:00Z" {
		t.Fatalf("unexpected target-closed strict details: %v", noSpawnDet)
	}

	withSpawn := CollaborationErrorReceipt("target-closed", "", dirtyDetails, true)
	if !strings.Contains(withSpawn.Error["message"].(string), "conversation_spawn") {
		t.Fatalf("canSpawn=true expected conversation_spawn guidance: %q", withSpawn.Error["message"])
	}
	if _, hasHint := withSpawn.Error["details"].(map[string]any)["hint"]; hasHint {
		t.Fatalf("target-closed must NEVER carry details.hint even when canSpawn=true")
	}

	// max-open-children points to conversation_terminate.
	maxChild := CollaborationErrorReceipt("max-open-children", "", map[string]any{"hint": "drop"}, true)
	if !strings.Contains(maxChild.Error["message"].(string), "conversation_terminate") {
		t.Fatalf("expected conversation_terminate guidance, got %q", maxChild.Error["message"])
	}

	// ModelError details sanitized via errors.PublicDiagnostics (preserves bounded upstream.message, strips unknown keys).
	mErr := errors.NewModel("model-error", false, "failed", map[string]any{
		"upstream": map[string]any{"type": "overloaded_error", "message": "raw upstream detail", "extra": "strip"},
		"unknown":  "strip",
	})
	mOutcome := CollaborationErrorReceiptFromError(mErr, "conversation_ask", false)
	mDet := mOutcome.Error["details"].(map[string]any)
	up := mDet["upstream"].(map[string]any)
	if mDet["unknown"] != nil || up["type"] != "overloaded_error" || up["message"] != "raw upstream detail" || up["extra"] != nil {
		t.Fatalf("expected sanitized bounded upstream diagnostics, got %v", mDet)
	}
}

// ==================== 6. All 17 Built-in Schemas, Registry & submit_turn_output Tests ====================

func TestAll17BuiltinSchemasAndStrictContracts(t *testing.T) {
	order := CanonicalBuiltinToolOrder()
	if len(order) != 17 {
		t.Fatalf("expected 17 built-in tools, got %d", len(order))
	}
	all := AllBuiltinTools(map[string]any{
		"type":       "object",
		"required":   []any{"answer"},
		"properties": map[string]any{"answer": map[string]any{"type": "string"}},
	})
	if len(all) != 17 {
		t.Fatalf("AllBuiltinTools returned %d tools, want 17", len(all))
	}
	for i, tool := range all {
		if tool.Name != order[i] {
			t.Fatalf("builtin[%d] got %q want %q", i, tool.Name, order[i])
		}
		if err := ValidateSchemaDefinition(tool.Parameters); err != nil {
			t.Fatalf("builtin %q has invalid JSON schema: %v", tool.Name, err)
		}
	}

	// conversation_spawn: optional non-blank prompt, NO initialMessage/instructions, additionalProperties: false.
	spawn := BuildConversationSpawnTool()
	if err := ValidateAgainstSchema(spawn.Parameters, map[string]any{"profileId": "worker"}); err != nil {
		t.Fatalf("conversation_spawn without prompt should pass: %v", err)
	}
	if err := ValidateAgainstSchema(spawn.Parameters, map[string]any{"profileId": "worker", "prompt": "Analyze logs"}); err != nil {
		t.Fatalf("conversation_spawn with non-blank prompt should pass: %v", err)
	}
	if err := ValidateAgainstSchema(spawn.Parameters, map[string]any{"profileId": "worker", "prompt": "   \t\n "}); err == nil {
		t.Fatalf("conversation_spawn MUST reject whitespace-only prompt")
	}
	if err := ValidateAgainstSchema(spawn.Parameters, map[string]any{"profileId": "worker", "initialMessage": "hi"}); err == nil {
		t.Fatalf("conversation_spawn MUST reject initialMessage")
	}
	if err := ValidateAgainstSchema(spawn.Parameters, map[string]any{"profileId": "worker", "instructions": "hi"}); err == nil {
		t.Fatalf("conversation_spawn MUST reject instructions")
	}

	// conversation_terminate: additionalProperties: false, NO .TrimSpace().
	term := BuildConversationTerminateTool()
	if err := ValidateAgainstSchema(term.Parameters, map[string]any{"targetId": "child-1"}); err != nil {
		t.Fatalf("conversation_terminate valid failed: %v", err)
	}
	if err := ValidateAgainstSchema(term.Parameters, map[string]any{"targetId": "child-1", "force": true}); err == nil {
		t.Fatalf("conversation_terminate MUST reject additional properties")
	}
	exactID, err := ParseTerminateArguments(map[string]any{"targetId": " child-1 "})
	if err != nil || exactID != " child-1 " {
		t.Fatalf("ParseTerminateArguments must NOT TrimSpace, got (%q, %v)", exactID, err)
	}
	if _, err := ParseTerminateArguments(map[string]any{"targetId": "child-1", "extra": 1}); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("ParseTerminateArguments must reject unknown keys, got %v", err)
	}

	// conversation_delegate: { targetId, prompt, artifactRefs? }.
	del := BuildConversationDelegateTool()
	if err := ValidateAgainstSchema(del.Parameters, map[string]any{
		"targetId":     "worker-1",
		"prompt":       "Run audit",
		"artifactRefs": []string{"p1." + strings.Repeat("a", 64)},
	}); err != nil {
		t.Fatalf("conversation_delegate valid failed: %v", err)
	}
	if err := ValidateAgainstSchema(del.Parameters, map[string]any{"targetId": "worker-1", "prompt": "x", "extra": true}); err == nil {
		t.Fatalf("conversation_delegate MUST reject extra keys")
	}

	// conversation_send: { targetId, content, autoWake?, artifactRefs? } (NO wakeMode).
	send := BuildConversationSendTool()
	if err := ValidateAgainstSchema(send.Parameters, map[string]any{
		"targetId":     "worker-1",
		"content":      "ping",
		"autoWake":     false,
		"artifactRefs": []string{strings.Repeat("b", 64)},
	}); err != nil {
		t.Fatalf("conversation_send valid failed: %v", err)
	}
	if err := ValidateAgainstSchema(send.Parameters, map[string]any{
		"targetId": "worker-1",
		"content":  "ping",
		"wakeMode": "always",
	}); err == nil {
		t.Fatalf("conversation_send MUST reject legacy wakeMode")
	}

	// read_artifact: { artifactRef, offset?, limit? } (NO callRef).
	ra := BuildReadArtifactTool()
	if err := ValidateAgainstSchema(ra.Parameters, map[string]any{
		"artifactRef": "p1." + strings.Repeat("d", 64),
		"offset":      0,
		"limit":       4096,
	}); err != nil {
		t.Fatalf("read_artifact valid failed: %v", err)
	}
	if err := ValidateAgainstSchema(ra.Parameters, map[string]any{
		"artifactRef": "p1." + strings.Repeat("d", 64),
		"callRef":     "legacy-call",
	}); err == nil {
		t.Fatalf("read_artifact MUST reject legacy callRef")
	}
}

func TestResolveEffectiveToolsAssembleSchemasAnd3PointRecheck(t *testing.T) {
	noopExec := func(ctx context.Context, args any, toolCtx definitions.ToolContext) (any, error) {
		return map[string]any{"ok": true}, nil
	}
	echoTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "echo_tool",
		Description: "Echo input text",
		Parameters: map[string]any{
			"type":       "object",
			"properties": map[string]any{"text": map[string]any{"type": "string"}},
		},
		Execute: noopExec,
	})
	if err != nil {
		t.Fatalf("DefineTool echo_tool: %v", err)
	}
	defTool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "deferred_scan",
		Description: "Deferred scanner",
		Parameters:  map[string]any{"type": "object"},
		Execute:     noopExec,
	})
	if err != nil {
		t.Fatalf("DefineTool deferred_scan: %v", err)
	}

	provider := map[string]any{
		"id":      "openai",
		"type":    "chat-completions",
		"baseUrl": "https://api.example.com/v1",
		"auth": map[string]any{
			"scheme":        "bearer",
			"credentialRef": "openai-key",
		},
		"models": []any{
			map[string]any{
				"id":              "gpt-4o",
				"contextTokens":   128_000,
				"maxOutputTokens": 4_096,
			},
		},
	}
	profile, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "root",
		Instructions: "You are helpful.",
		Models:       definitions.ProfileModelsOptions{Default: "openai/gpt-4o"},
		Tools:        []string{"echo_tool", "deferred_scan"},
		DeferredTools: []string{
			"deferred_scan",
		},
		Completion: definitions.CompletionPolicy{
			Mode: definitions.CompletionModeStrict,
			OutputSchema: map[string]any{
				"type":       "object",
				"required":   []any{"summary"},
				"properties": map[string]any{"summary": map[string]any{"type": "string"}},
			},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Providers:       []map[string]any{provider},
		Profiles:        []*definitions.ProfileDefinition{profile},
		RegisteredTools: []*definitions.ToolDefinition{echoTool, defTool},
	})
	if err != nil {
		t.Fatalf("BuildHostSurfaceSnapshot: %v", err)
	}

	conv := &records.ConversationRecord{
		ConversationID: "main",
		ProfileKey:     "root",
		ToolPool: records.ConversationToolPool{
			Mode:  "locked",
			Tools: []string{"echo_tool", "deferred_scan"},
		},
		ActiveBinding: records.ActiveBinding{
			Model:        "openai/gpt-4o",
			LoadedSkills: []string{},
		},
		Lifecycle: records.LifecycleActive,
	}

	eval := ResolveEffectiveTools(ResolveToolsInput{
		Snapshot:         snap,
		Profile:          profile,
		Conversation:     conv,
		SessionOverrides: surface.EmptyOverridesLayer(),
		MemoryOverrides:  surface.EmptyOverridesLayer(),
	})

	wireTools, fps := AssembleOutboundToolSchemas(eval)
	if len(wireTools) == 0 {
		t.Fatalf("expected outbound wire tools")
	}
	// Verify real submit_turn_output & read_artifact schemas were injected (not stubs!).
	foundSubmit := false
	foundReadArt := false
	for _, wt := range wireTools {
		switch wt["name"] {
		case SubmitTurnOutputToolName:
			foundSubmit = true
			params := wt["parameters"].(map[string]any)
			props := params["properties"].(map[string]any)
			if _, ok := props["summary"]; !ok {
				t.Fatalf("submit_turn_output missing profile outputSchema properties: %v", params)
			}
		case ReadArtifactToolName:
			foundReadArt = true
			params := wt["parameters"].(map[string]any)
			if params["additionalProperties"] != false {
				t.Fatalf("read_artifact missing real schema: %v", params)
			}
		}
	}
	if !foundSubmit || !foundReadArt {
		t.Fatalf("expected real submit_turn_output (%v) and read_artifact (%v)", foundSubmit, foundReadArt)
	}
	echoFP := fps["echo_tool"]
	if !util.IsValidArtifactRef(echoFP) {
		t.Fatalf("expected 64-hex fingerprint for echo_tool, got %q", echoFP)
	}

	// 3-point pre-dispatch recheck:
	// (a) Active tool with matching fingerprint -> Allowed!
	okRes := CheckToolDispatchAllowed(eval, "echo_tool", echoFP)
	if !okRes.Allowed || okRes.Def == nil || okRes.Code != "" {
		t.Fatalf("expected allowed dispatch, got %+v", okRes)
	}

	// (b) Un-admitted deferred tool or session-disabled tool -> tool-disabled!
	defRes := CheckToolDispatchAllowed(eval, "deferred_scan", "")
	if defRes.Allowed || defRes.Code != "tool-disabled" {
		t.Fatalf("expected tool-disabled for un-admitted deferred tool, got %+v", defRes)
	}
	disabledMem := surface.EmptyOverridesLayer()
	disabledMem.Tools["echo_tool"] = surface.ToolOverrideDisabled
	disRes := RecheckDomainToolBeforeDispatch(ResolveToolsInput{
		Snapshot:        snap,
		Profile:         profile,
		Conversation:    conv,
		MemoryOverrides: disabledMem,
	}, "echo_tool", echoFP)
	if disRes.Allowed || disRes.Code != "tool-disabled" {
		t.Fatalf("expected tool-disabled after memory override, got %+v", disRes)
	}

	// (c) Fingerprint drift -> tool-changed!
	changedRes := CheckToolDispatchAllowed(eval, "echo_tool", strings.Repeat("0", 64))
	if changedRes.Allowed || changedRes.Code != "tool-changed" || changedRes.LiveFingerprint != echoFP {
		t.Fatalf("expected tool-changed on fingerprint mismatch, got %+v", changedRes)
	}
}

func TestValidateAndEvaluateSubmitTurnOutput(t *testing.T) {
	strictProfile := &definitions.ProfileDefinition{
		ID: "strict-prof",
		Completion: definitions.CompletionPolicy{
			Mode: definitions.CompletionModeStrict,
			OutputSchema: map[string]any{
				"type":                 "object",
				"required":             []any{"score", "summary"},
				"additionalProperties": false,
				"properties": map[string]any{
					"score":   map[string]any{"type": "integer", "minimum": 0, "maximum": 100},
					"summary": map[string]any{"type": "string", "minLength": 1},
				},
			},
		},
	}

	// Valid args pass and preserve json.Number.
	out, err := ValidateSubmitTurnOutput(strictProfile, map[string]any{
		"score":   json.Number("95"),
		"summary": "All green",
	})
	if err != nil {
		t.Fatalf("ValidateSubmitTurnOutput valid: %v", err)
	}
	outObj := out.(map[string]any)
	if outObj["score"] != json.Number("95") || outObj["summary"] != "All green" {
		t.Fatalf("unexpected validated output: %#v", outObj)
	}

	// Schema mismatch (float for integer) fails with 400 invalid-output.
	if _, err := ValidateSubmitTurnOutput(strictProfile, map[string]any{
		"score":   json.Number("95.5"),
		"summary": "bad score",
	}); !errors.IsCode(err, "invalid-output") {
		t.Fatalf("expected invalid-output for fractional score, got %v", err)
	}

	// Open profile fails with 400 invalid-tool.
	openProfile := &definitions.ProfileDefinition{
		ID:         "open-prof",
		Completion: definitions.CompletionPolicy{Mode: definitions.CompletionModeOpen},
	}
	if _, err := ValidateSubmitTurnOutput(openProfile, map[string]any{"summary": "hi"}); !errors.IsCode(err, "invalid-tool") {
		t.Fatalf("expected invalid-tool for open profile, got %v", err)
	}

	// EvaluateTurnOutput with OutputValidate callback: normalized acceptance, rejection, timeout.
	strictProfile.Completion.OutputValidate = func(ctx context.Context, candidate any, valCtx definitions.TurnValidationContext) (definitions.ValidationVerdict, error) {
		obj := candidate.(map[string]any)
		if obj["summary"] == "reject-me" {
			return definitions.ValidationVerdict{
				Accepted: false,
				Code:     "custom-reject",
				Feedback: "Missing citation",
			}, nil
		}
		if obj["summary"] == "slow" {
			select {
			case <-ctx.Done():
				return definitions.ValidationVerdict{}, ctx.Err()
			case <-time.After(2 * time.Second):
			}
		}
		return definitions.ValidationVerdict{
			Accepted:         true,
			NormalizedOutput: map[string]any{"score": 100, "summary": "normalized"},
		}, nil
	}

	evOK := EvaluateTurnOutput(t.Context(), strictProfile, `{"score":95,"summary":"ok"}`, definitions.TurnValidationContext{}, nil)
	if !evOK.Accepted || evOK.Output.(map[string]any)["summary"] != "normalized" {
		t.Fatalf("expected normalized acceptance, got %+v", evOK)
	}

	evRej := EvaluateTurnOutput(t.Context(), strictProfile, `{"score":50,"summary":"reject-me"}`, definitions.TurnValidationContext{}, nil)
	if evRej.Accepted || evRej.Code != "custom-reject" || !strings.Contains(evRej.ReceiptContent, "Missing citation") {
		t.Fatalf("expected structured rejection, got %+v", evRej)
	}

	timeoutMS := uint64(30)
	evTO := EvaluateTurnOutput(t.Context(), strictProfile, `{"score":50,"summary":"slow"}`, definitions.TurnValidationContext{}, &timeoutMS)
	if evTO.Accepted || evTO.Code != "tool-timeout" {
		t.Fatalf("expected tool-timeout, got %+v", evTO)
	}
}

func TestCanonicalBuiltinOrderMatchesSurfaceSingleSourceOfTruth(t *testing.T) {
	if !slices.Equal(CanonicalBuiltinToolOrder(), surface.CanonicalBuiltinToolOrder) {
		t.Fatalf("builtin order drifted from surface.CanonicalBuiltinToolOrder")
	}
}

func TestPrepareToolArgumentsParsePassthroughAndJournalResolve(t *testing.T) {
	noopExec := func(ctx context.Context, args any, toolCtx definitions.ToolContext) (any, error) {
		return nil, nil
	}
	tool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "custom_parse",
		Description: "Validates custom parse passthrough",
		Parameters: map[string]any{
			"type":                 "object",
			"required":             []any{"n"},
			"additionalProperties": false,
			"properties":           map[string]any{"n": map[string]any{"type": "integer"}},
		},
		Parse: func(raw any) (any, error) {
			obj := raw.(map[string]any)
			if obj["n"] == json.Number("13") {
				return nil, errors.NewService("unlucky-number", 422, "13 rejected by host", nil)
			}
			return obj, nil
		},
		Execute: noopExec,
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}

	// Valid payload passes preserving json.Number.
	prep, err := PrepareToolArguments(tool, `{"n": 42}`)
	if err != nil {
		t.Fatalf("PrepareToolArguments valid: %v", err)
	}
	if prep.(map[string]any)["n"] != json.Number("42") {
		t.Fatalf("expected json.Number(42), got %#v", prep)
	}

	// Host Parse ServiceError passes through unmodified (never rewritten to invalid-arguments).
	if _, err := PrepareToolArguments(tool, `{"n": 13}`); !errors.IsCode(err, "unlucky-number") {
		t.Fatalf("expected host unlucky-number passthrough, got %v", err)
	}

	// Schema violation returns invalid-arguments.
	if _, err := PrepareToolArguments(tool, `{"n": 3.5}`); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected invalid-arguments for float n, got %v", err)
	}

	// Oversized raw arguments rejected with tool-arguments-too-large.
	if _, err := PrepareToolArguments(tool, `{"n":"`+strings.Repeat("a", MaxArgumentBytes)+`"}`); !errors.IsCode(err, "tool-arguments-too-large") {
		t.Fatalf("expected tool-arguments-too-large, got %v", err)
	}

	// Journal-backed ResolveEffectiveTools derives admitted deferred tools and monotonic descendants.
	base := t.TempDir()
	j, err := storage.OpenJournal(filepath.Join(base, "journal.jsonl"), storage.JournalOpenOptions{
		ArtifactsDir: filepath.Join(base, "artifacts"),
		IndexDir:     filepath.Join(base, "index"),
	})
	if err != nil {
		t.Fatalf("OpenJournal: %v", err)
	}
	if _, err := j.Append([]storage.Change{
		{ID: records.SessionMetaKey, Value: map[string]any{
			"sessionId":          "sess-reg",
			"schemaVersion":      records.SessionSchemaVersion,
			"rootConversationId": "main",
			"createdAt":          "2026-01-01T00:00:00Z",
		}},
		{ID: records.ConversationKey("child-closed"), Value: map[string]any{
			"conversationId": "child-closed",
			"parentId":       "main",
			"lifecycle":      "closed",
		}},
		{ID: records.CallKey("search-1"), Value: map[string]any{
			"callRef":        "search-1",
			"conversationId": "main",
			"name":           "search_tools",
			"status":         "succeeded",
			"evidence": map[string]any{
				"value": map[string]any{
					"admitted": []any{"custom_parse"},
				},
			},
			"turnId":    "t1",
			"requestId": "r1",
		}},
	}); err != nil {
		t.Fatalf("Append: %v", err)
	}

	provider := map[string]any{
		"id":      "openai",
		"type":    "chat-completions",
		"baseUrl": "https://api.example.com/v1",
		"auth":    map[string]any{"scheme": "bearer", "credentialRef": "k"},
		"models":  []any{map[string]any{"id": "m1", "contextTokens": 64_000, "maxOutputTokens": 4_096}},
	}
	allowCfg := true
	profile, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:            "root",
		Models:        definitions.ProfileModelsOptions{Default: "openai/m1"},
		Tools:         []string{"custom_parse"},
		DeferredTools: []string{"custom_parse"},
		Delegation: &definitions.DelegationOptions{
			AllowedProfiles: []string{"root"},
			MaxDepth:        2,
			MaxOpenChildren: 2,
			AllowConfigure:  &allowCfg,
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	snap, err := surface.BuildSurfaceSnapshot(surface.BuildSurfaceOptions{
		Providers:       []map[string]any{provider},
		Profiles:        []*definitions.ProfileDefinition{profile},
		RegisteredTools: []*definitions.ToolDefinition{tool},
	})
	if err != nil {
		t.Fatalf("BuildSurfaceSnapshot: %v", err)
	}
	conv := &records.ConversationRecord{
		ConversationID: "main",
		ProfileKey:     "root",
		RemainingDepth: 0, // canSpawn=false, but closed descendant keeps canManageChildren & canConfigure sticky!
		ToolPool:       records.ConversationToolPool{Mode: "locked", Tools: []string{"custom_parse"}},
		ActiveBinding:  records.ActiveBinding{Model: "openai/m1", LoadedSkills: []string{}},
		Lifecycle:      records.LifecycleActive,
	}
	eval := ResolveEffectiveTools(ResolveToolsInput{
		Snapshot:     snap,
		Profile:      profile,
		Conversation: conv,
		Journal:      j,
	})
	if eval.CanSpawn || !eval.CanManageChildren || !eval.CanConfigure {
		t.Fatalf("expected monotonic sticky child management with closed descendant, got spawn=%v manage=%v cfg=%v",
			eval.CanSpawn, eval.CanManageChildren, eval.CanConfigure)
	}
	if _, ok := eval.ActiveDomainByName["custom_parse"]; !ok {
		t.Fatalf("expected deferred custom_parse admitted from Journal search_tools call")
	}
}

func TestP0_1_OutputValidateAndProjectionPanicRecovery(t *testing.T) {
	dir := t.TempDir()

	// 1. Panicking OutputValidate translates cleanly to validation-callback-failed rejection.
	prof, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "strict-panic",
		Instructions: "test",
		Models:       definitions.ProfileModelsOptions{Default: "p/m1"},
		Completion: definitions.CompletionPolicy{
			Mode:         definitions.CompletionModeStrict,
			OutputSchema: map[string]any{"type": "object", "properties": map[string]any{"ok": map[string]any{"type": "boolean"}}},
			OutputValidate: func(context.Context, any, definitions.TurnValidationContext) (definitions.ValidationVerdict, error) {
				panic("boom-validator")
			},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}
	eval := EvaluateTurnOutput(t.Context(), prof, `{"ok":true}`, definitions.TurnValidationContext{
		SessionID: "s1", ConversationID: "main", TurnID: "t1",
	}, nil)
	if eval.Accepted || eval.Code != "validation-callback-failed" || !strings.Contains(eval.Feedback, "boom-validator") {
		t.Fatalf("expected validation-callback-failed on panicking OutputValidate, got %+v", eval)
	}

	// 2. Panicking ToModel translates cleanly to 500 invalid-tool-projection error.
	toModelPanicTool := &definitions.ToolDefinition{
		Name: "panic_to_model",
		ToModel: func(any) string {
			panic("boom-to-model")
		},
	}
	_, projErr := ProjectToolResult(toModelPanicTool, map[string]any{"k": "v"}, 4096, dir, "s1", "c1")
	if !errors.IsCode(projErr, "invalid-tool-projection") || !strings.Contains(projErr.Error(), "boom-to-model") {
		t.Fatalf("expected invalid-tool-projection from panicking ToModel, got %v", projErr)
	}

	// 3. Panicking ToModelParts translates cleanly to 500 invalid-tool-projection error.
	toModelPartsPanicTool := &definitions.ToolDefinition{
		Name: "panic_to_model_parts",
		ToModelParts: func(any) []definitions.ContentPart {
			panic("boom-to-model-parts")
		},
	}
	_, projErr = ProjectToolResult(toModelPartsPanicTool, map[string]any{"k": "v"}, 4096, dir, "s1", "c2")
	if !errors.IsCode(projErr, "invalid-tool-projection") || !strings.Contains(projErr.Error(), "boom-to-model-parts") {
		t.Fatalf("expected invalid-tool-projection from panicking ToModelParts, got %v", projErr)
	}
}

// ==================== 7. Wave 1C Regression Tests (B-P1-30, B-P1-32, B-P1-33, B-P2-9, B-P2-10) ====================

func TestEvaluateTurnOutputCancellationAndConciseAcceptedReceipt(t *testing.T) {
	prof, err := definitions.DefineProfile(definitions.ProfileOptions{
		ID:           "strict-cancel",
		Instructions: "test",
		Models:       definitions.ProfileModelsOptions{Default: "p/m1"},
		Completion: definitions.CompletionPolicy{
			Mode: definitions.CompletionModeStrict,
			OutputSchema: map[string]any{
				"type":       "object",
				"required":   []any{"blob"},
				"properties": map[string]any{"blob": map[string]any{"type": "string"}},
			},
			OutputValidate: func(ctx context.Context, candidate any, _ definitions.TurnValidationContext) (definitions.ValidationVerdict, error) {
				<-ctx.Done()
				return definitions.ValidationVerdict{}, ctx.Err()
			},
		},
	})
	if err != nil {
		t.Fatalf("DefineProfile: %v", err)
	}

	// 1. Parent context cancellation (NOT validation timeout) MUST classify as "cancelled".
	parentCtx, cancelParent := context.WithCancel(t.Context())
	go func() {
		time.Sleep(15 * time.Millisecond)
		cancelParent()
	}()
	longTimeout := uint64(5_000)
	evCancel := EvaluateTurnOutput(parentCtx, prof, `{"blob":"hello"}`, definitions.TurnValidationContext{}, &longTimeout)
	if evCancel.Accepted || evCancel.Code != "cancelled" {
		t.Fatalf("expected cancelled on parent ctx cancel, got %+v", evCancel)
	}

	// 2. Large accepted output (~700 KiB) MUST keep ReceiptContent concise (`{"accepted":true}`),
	// never blowing past MaxRecordBytes.
	prof.Completion.OutputValidate = nil
	bigBlob := strings.Repeat("x", 700_000)
	evBig := EvaluateTurnOutput(t.Context(), prof, `{"blob":"`+bigBlob+`"}`, definitions.TurnValidationContext{}, nil)
	if !evBig.Accepted {
		t.Fatalf("expected large valid output accepted, got %+v", evBig)
	}
	if evBig.ReceiptContent != `{"accepted":true}` {
		t.Fatalf("expected concise accepted receipt, got len=%d content=%q", len(evBig.ReceiptContent), evBig.ReceiptContent[:min(64, len(evBig.ReceiptContent))])
	}
	if len(evBig.Output.(map[string]any)["blob"].(string)) != len(bigBlob) {
		t.Fatalf("accepted Output payload must still preserve full output")
	}
}

func TestRecallContextCanonicalSchema(t *testing.T) {
	rc := BuildRecallContextTool()
	params := rc.Parameters
	if _, hasReq := params["required"]; hasReq {
		t.Fatalf("v2.0.0 flat recall_context schema MUST omit top-level required, got %#v", params["required"])
	}
	if _, hasOneOf := params["oneOf"]; hasOneOf {
		t.Fatalf("v2.0.0 flat recall_context schema MUST omit oneOf")
	}
	if _, hasAnyOf := params["anyOf"]; hasAnyOf {
		t.Fatalf("v2.0.0 flat recall_context schema MUST omit anyOf")
	}
	if ap, ok := params["additionalProperties"].(bool); !ok || ap {
		t.Fatalf("recall_context schema MUST set additionalProperties: false, got %#v", params["additionalProperties"])
	}
	props, _ := params["properties"].(map[string]any)
	wantKeys := []string{"callId", "cursor", "detail", "endUnitId", "limit", "messageIndex", "offset", "query", "startUnitId"}
	gotKeys := slices.Sorted(maps.Keys(props))
	if !slices.Equal(gotKeys, wantKeys) {
		t.Fatalf("recall_context properties = %v, want %v", gotKeys, wantKeys)
	}
	for _, valid := range []map[string]any{
		{"query": "deadlock", "limit": 5},
		{"startUnitId": "u_1", "endUnitId": "u_3", "detail": "compact"},
		{"messageIndex": 12, "callId": "call_1", "offset": 0, "limit": 4096},
	} {
		if err := ValidateAgainstSchema(params, valid); err != nil {
			t.Fatalf("valid recall_context args %v rejected: %v", valid, err)
		}
	}
	if err := ValidateAgainstSchema(params, map[string]any{"startUnitId": "u_1", "question": "legacy"}); err == nil {
		t.Fatal("recall_context schema MUST reject removed legacy question field")
	}
}

func TestResolvePreparedReferenceCorruptJSONReturnsArtifactUnavailable(t *testing.T) {
	dir := t.TempDir()
	// Write a > 64 KiB non-JSON payload via storage.WriteVerifiedArtifact so SHA-256 & byte length match,
	// exercising the JSON decode failure branch specifically.
	badPayload := append([]byte("{not-json:"), bytes.Repeat([]byte("a"), InlineArgumentBytes+128)...)
	sha, err := storage.WriteVerifiedArtifact(dir, ".json", badPayload)
	if err != nil {
		t.Fatalf("WriteVerifiedArtifact: %v", err)
	}
	stub := map[string]any{
		"artifactRef": sha,
		"bytes":       len(badPayload),
	}
	_, err = ResolvePreparedReference(dir, stub)
	se, ok := errors.AsServiceError(err)
	if !ok || se.Code != "artifact-unavailable" || se.Status != 503 {
		t.Fatalf("expected 503 artifact-unavailable on corrupt offloaded JSON, got %v", err)
	}
}

func TestNonFiniteJSONNumbersAndPreparedOversizedCode(t *testing.T) {
	// 1. Overflow JSON number (1e999) in SummarizeToolArguments MUST classify as _invalidJsonArguments.
	for _, raw := range []string{`{"x":1e999}`, `{"nested":[-1e999],"ok":"v"}`, `1e999`} {
		s := SummarizeToolArguments(raw, false, "")
		obj := mustDecodeObj(t, s)
		if obj["_invalidJsonArguments"] != true {
			t.Fatalf("raw %q: expected _invalidJsonArguments=true, got %s", raw, s)
		}
	}

	// 2. PrepareToolArguments rejects non-finite JSON numbers with 400 invalid-arguments.
	tool, err := definitions.DefineTool(definitions.ToolOptions{
		Name:        "num_tool",
		Description: "Tests non-finite number & parse expansion",
		Parameters:  map[string]any{"type": "object"},
		Parse: func(raw any) (any, error) {
			obj := raw.(map[string]any)
			if obj["expand"] == true {
				return map[string]any{"big": strings.Repeat("z", MaxArgumentBytes+10)}, nil
			}
			return obj, nil
		},
		Execute: func(ctx context.Context, args any, toolCtx definitions.ToolContext) (any, error) {
			return nil, nil
		},
	})
	if err != nil {
		t.Fatalf("DefineTool: %v", err)
	}
	if _, err := PrepareToolArguments(tool, `{"n":1e999}`); !errors.IsCode(err, "invalid-arguments") {
		t.Fatalf("expected invalid-arguments for 1e999, got %v", err)
	}

	// 3. Parse-expanded oversized prepared arguments MUST fail with 400 tool-arguments-too-large.
	_, err = PrepareToolArguments(tool, `{"expand":true}`)
	if se, ok := errors.AsServiceError(err); !ok || se.Code != "tool-arguments-too-large" || se.Status != 400 {
		t.Fatalf("expected 400 tool-arguments-too-large on expanded prepared args, got %v", err)
	}
}

func TestCollaborationErrorReceiptFromErrorEmptyToolName(t *testing.T) {
	// Nil error + empty toolName must NOT produce leading-space " failed".
	out := CollaborationErrorReceiptFromError(nil, "", false)
	msg, _ := out.Error["message"].(string)
	if msg != "collaboration tool failed" {
		t.Fatalf("expected %q, got %q", "collaboration tool failed", msg)
	}

	// ServiceError with empty message + empty toolName.
	outSvc := CollaborationErrorReceiptFromError(errors.NewService("target-not-found", 404, "", nil), "   ", false)
	msgSvc, _ := outSvc.Error["message"].(string)
	if msgSvc != "collaboration tool failed (target-not-found)." {
		t.Fatalf("expected clean fallback message, got %q", msgSvc)
	}

	// ModelError with empty message + empty toolName.
	outMod := CollaborationErrorReceiptFromError(errors.NewModel("upstream-error", true, "", nil), "", false)
	msgMod, _ := outMod.Error["message"].(string)
	if msgMod != "collaboration tool model call failed (upstream-error)." {
		t.Fatalf("expected clean model fallback message, got %q", msgMod)
	}
}

// ==================== Helpers ====================

func mustCanon(t *testing.T, v any) []byte {
	t.Helper()
	b, err := util.CanonicalJSONBytes(v)
	if err != nil {
		t.Fatalf("CanonicalJSONBytes: %v", err)
	}
	return b
}

func mustDecodeObj(t *testing.T, s string) map[string]any {
	t.Helper()
	v, err := util.DecodeStrictJSON([]byte(s))
	if err != nil {
		t.Fatalf("DecodeStrictJSON(%q): %v", s, err)
	}
	obj, ok := v.(map[string]any)
	if !ok {
		t.Fatalf("expected JSON object, got %T", v)
	}
	return obj
}
