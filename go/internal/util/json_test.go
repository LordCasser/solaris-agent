package util

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"math"
	"testing"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

func TestEncodeJSONStringAndNoEscape(t *testing.T) {
	// Must NOT escape <, >, &, U+2028, U+2029.
	in := "<tag>&\u2028\u2029汉字\"\\\b\f\n\r\t\x00\x1f"
	got := string(EncodeJSONString(nil, in))
	want := "\"<tag>&\u2028\u2029汉字\\\"\\\\\\b\\f\\n\\r\\t\\u0000\\u001f\""
	if got != want {
		t.Fatalf("EncodeJSONString mismatch:\n got: %q\nwant: %q", got, want)
	}
	if n := SerializedInnerJSONBytes("<a&b>"); n != 5 {
		t.Fatalf("expected SerializedInnerJSONBytes(<a&b>)=5, got %d", n)
	}

	// Invalid UTF-8 bytes replaced with U+FFFD.
	invalid := "a\xffb"
	encodedInvalid := string(EncodeJSONString(nil, invalid))
	if encodedInvalid != "\"a\uFFFDb\"" {
		t.Fatalf("invalid UTF-8 encoding mismatch: got %q", encodedInvalid)
	}

	// MarshalNoEscape preserves unescaped HTML and U+2028/U+2029 and literal \\u2028.
	payload := struct {
		HTML    string `json:"html"`
		Sep     string `json:"sep"`
		Literal string `json:"literal"`
	}{
		HTML:    "<a>&</a>",
		Sep:     "x\u2028y\u2029z",
		Literal: `\u2028`,
	}
	raw, err := MarshalNoEscape(payload)
	if err != nil {
		t.Fatalf("MarshalNoEscape failed: %v", err)
	}
	wantRaw := "{\"html\":\"<a>&</a>\",\"sep\":\"x\u2028y\u2029z\",\"literal\":\"\\\\u2028\"}"
	if string(raw) != wantRaw {
		t.Fatalf("MarshalNoEscape mismatch:\n got: %s\nwant: %s", raw, wantRaw)
	}
	if bytes.HasSuffix(raw, []byte{'\n'}) {
		t.Fatal("MarshalNoEscape must not append trailing newline")
	}
}

func TestCanonicalJSONBytes(t *testing.T) {
	v := map[string]any{
		"z":    math.Copysign(0, -1), // -0.0 -> 0
		"a":    "<script>&\u2028\u2029</script>",
		"num":  json.Number("1.0"),
		"exp":  json.Number("1e0"),
		"big":  uint64(MaxSafeInt),
		"list": []any{map[string]any{"b": 2, "a": 1}, nil, true, false},
	}
	got, err := CanonicalJSONBytes(v)
	if err != nil {
		t.Fatalf("CanonicalJSONBytes failed: %v", err)
	}
	want := "{\"a\":\"<script>&\u2028\u2029</script>\",\"big\":9007199254740991,\"exp\":1,\"list\":[{\"a\":1,\"b\":2},null,true,false],\"num\":1,\"z\":0}"
	if string(got) != want {
		t.Fatalf("CanonicalJSONBytes mismatch:\n got: %s\nwant: %s", got, want)
	}

	// NaN and ±Inf rejected.
	for _, bad := range []any{math.NaN(), math.Inf(1), math.Inf(-1), float32(math.NaN())} {
		if _, err := CanonicalJSONBytes(bad); !errors.IsCode(err, "invalid-json") {
			t.Fatalf("expected invalid-json for %v, got %v", bad, err)
		}
	}
}

func TestDecodeStrictJSON(t *testing.T) {
	v, err := DecodeStrictJSON([]byte(`{"n":9007199254740991}`))
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	obj := v.(map[string]any)
	num, ok := obj["n"].(json.Number)
	if !ok || num != "9007199254740991" {
		t.Fatalf("expected json.Number 9007199254740991, got %T %v", obj["n"], obj["n"])
	}

	// Reject trailing garbage.
	for _, bad := range []string{`{"a":1} trailing`, `123 456`, `true false`, ``, `{bad`} {
		if _, err := DecodeStrictJSON([]byte(bad)); !errors.IsCode(err, "invalid-json") {
			t.Fatalf("expected invalid-json for %q, got %v", bad, err)
		}
	}
}

func TestParseSafeNonNegInt(t *testing.T) {
	validCases := []struct {
		in   any
		want uint64
	}{
		{0, 0},
		{int64(42), 42},
		{uint64(MaxSafeInt), MaxSafeInt},
		{float64(0), 0},
		{math.Copysign(0, -1), 0},
		{float64(MaxSafeInt), MaxSafeInt},
		{json.Number("0"), 0},
		{json.Number("-0"), 0},
		{json.Number("-0.0"), 0},
		{json.Number("1.0"), 1},
		{json.Number("1e0"), 1},
		{json.Number("1.5e2"), 150},
		{json.Number("9007199254740991"), MaxSafeInt},
		{json.Number("9007199254740991.0"), MaxSafeInt},
		{json.Number("0e99999999999999999999"), 0},
	}
	for _, tc := range validCases {
		got, ok := ParseSafeNonNegInt(tc.in)
		if !ok || got != tc.want {
			t.Fatalf("ParseSafeNonNegInt(%T(%v)) = (%d, %v), want (%d, true)", tc.in, tc.in, got, ok, tc.want)
		}
	}

	invalidCases := []any{
		nil,
		true,
		false,
		"123",
		-1,
		int64(-1),
		uint64(MaxSafeInt + 1),
		float64(MaxSafeInt + 2),
		float64(1.5),
		math.NaN(),
		math.Inf(1),
		json.Number("9007199254740992"),
		json.Number("9007199254740991.4"),
		json.Number("9007199254740990.5"),
		json.Number("-1"),
		json.Number("1.25"),
		json.Number("1e-1"),
		json.Number("1e100000000"),
		json.Number("1/2"),
		json.Number("+1"),
		json.Number("01"),
		json.Number(""),
	}
	for _, bad := range invalidCases {
		if got, ok := ParseSafeNonNegInt(bad); ok {
			t.Fatalf("ParseSafeNonNegInt(%T(%v)) unexpectedly succeeded with %d", bad, bad, got)
		}
	}
}

func TestCheckedAddSafeInt(t *testing.T) {
	sum, err := CheckedAddSafeInt(MaxSafeInt-10, 10)
	if err != nil || sum != MaxSafeInt {
		t.Fatalf("expected MaxSafeInt, got (%d, %v)", sum, err)
	}
	for _, pair := range [][2]uint64{
		{MaxSafeInt, 1},
		{MaxSafeInt + 1, 0},
		{math.MaxUint64, 1},
		{MaxSafeInt / 2, MaxSafeInt/2 + 2},
	} {
		_, err := CheckedAddSafeInt(pair[0], pair[1])
		se, ok := errors.AsServiceError(err)
		if !ok || se.Code != "usage-overflow" || se.Status != 503 {
			t.Fatalf("CheckedAddSafeInt(%d, %d): expected 503 usage-overflow, got %v", pair[0], pair[1], err)
		}
	}
}

func TestOnlyKeysDeepCloneAndSHA256(t *testing.T) {
	if err := OnlyKeys(map[string]any{"a": 1, "b": 2}, []string{"a", "b", "c"}, "invalid-input"); err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if err := OnlyKeys(map[string]any{"A": 1}, []string{"a"}, "invalid-input"); !errors.IsCode(err, "invalid-input") {
		t.Fatalf("expected case-sensitive invalid-input, got %v", err)
	}

	orig := map[string]any{"nested": []any{map[string]any{"k": "v"}}}
	cloned := DeepCloneJSON(orig).(map[string]any)
	cloned["nested"].([]any)[0].(map[string]any)["k"] = "mutated"
	if orig["nested"].([]any)[0].(map[string]any)["k"] != "v" {
		t.Fatal("DeepCloneJSON aliased nested map")
	}

	if got := SHA256Hex([]byte("abc")); got != "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad" {
		t.Fatalf("unexpected sha256: %s", got)
	}
}

type fakeClock struct {
	now time.Time
}

func (f *fakeClock) Now() time.Time { return f.now }
func (f *fakeClock) NowISO() string { return FormatISO(f.now) }
func (f *fakeClock) After(d time.Duration) <-chan time.Time {
	ch := make(chan time.Time, 1)
	ch <- f.now.Add(d)
	return ch
}

func TestClockIDsAndUTF8Helpers(t *testing.T) {
	fixed := time.Date(2026, 1, 1, 10, 0, 0, 0, time.UTC)
	restore := UseClock(&fakeClock{now: fixed})
	t.Cleanup(restore)

	if got := NowISO(); got != "2026-01-01T10:00:00.000Z" {
		t.Fatalf("unexpected NowISO: %q", got)
	}
	if got := DeadlineAfterMS(60_000); got != "2026-01-01T10:01:00.000Z" {
		t.Fatalf("unexpected DeadlineAfterMS: %q", got)
	}
	if Expired("2026-01-01T10:01:00.000Z") || !Expired("2026-01-01T10:00:00.000Z") || !Expired("bad-time") || Expired("") {
		t.Fatal("unexpected Expired semantics")
	}
	restore()
	restore() // idempotent

	if !IsValidUUID(NewUUID()) {
		t.Fatal("NewUUID failed IsValidUUID")
	}
	if !IsValidRequestID(NewID("req")) {
		t.Fatal("NewID failed IsValidRequestID")
	}
	if !IsValidArtifactRef(SHA256Hex([]byte("x"))) || !IsValidContinuationRef("p1."+SHA256Hex([]byte("x"))) {
		t.Fatal("artifact/continuation ref validation failed")
	}
	if !IsValidUnitID("u_1") || !IsValidUnitID("c_42") || IsValidUnitID("u_0") || IsValidUnitID("x_1") {
		t.Fatal("IsValidUnitID failed")
	}
	if !IsWindowsReservedName("con") || !IsWindowsReservedName("COM1.txt ") || !IsWindowsReservedName("nul...") || IsWindowsReservedName("console") {
		t.Fatal("IsWindowsReservedName failed")
	}

	if got := TruncateUTF8Bytes("😀中文", 5); got != "😀" {
		t.Fatalf("TruncateUTF8Bytes got %q", got)
	}
	if got := TruncateUTF8Codepoints("😀中文测试", 3); got != "😀中文" {
		t.Fatalf("TruncateUTF8Codepoints got %q", got)
	}

	for _, sample := range [][]byte{[]byte("a"), []byte("ab"), []byte("abc"), {0x89, 'P', 'N', 'G', 0x00, 0xff}} {
		enc := base64.StdEncoding.EncodeToString(sample)
		dec, err := StrictBase64Decode(" " + enc + "\n")
		if err != nil || !bytes.Equal(dec, sample) {
			t.Fatalf("StrictBase64Decode roundtrip failed for %x: %v", sample, err)
		}
	}
	for _, bad := range []string{"", "abc", "ab=c", "QR=="} {
		if _, err := StrictBase64Decode(bad); !errors.IsCode(err, "invalid-base64") {
			t.Fatalf("expected invalid-base64 for %q, got %v", bad, err)
		}
	}
}

func TestP1_5_DeepCloneJSONTypedSlicesAndMaps(t *testing.T) {
	models := []map[string]any{
		{
			"id":            "m1",
			"contextTokens": 32_000,
			"nestedInts":    []int{1, 2, 3},
			"nestedMap":     map[string][]string{"tags": {"a", "b"}},
			"raw":           []byte("hello"),
			"arr":           [2]string{"x", "y"},
		},
	}
	orig := map[string]any{
		"id":       "prov",
		"models":   models,
		"nilSlice": ([]map[string]any)(nil),
		"nilMap":   (map[string]int)(nil),
	}

	cloned, ok := DeepCloneJSON(orig).(map[string]any)
	if !ok {
		t.Fatalf("expected map[string]any, got %T", cloned)
	}

	// Mutate EVERY nested typed slice and map in orig.
	models[0]["id"] = "MUTATED"
	models[0]["nestedInts"].([]int)[0] = 999
	models[0]["nestedMap"].(map[string][]string)["tags"][0] = "MUTATED"
	models[0]["nestedMap"].(map[string][]string)["extra"] = []string{"bad"}
	models[0]["raw"].([]byte)[0] = 'X'

	clonedModels, ok := cloned["models"].([]map[string]any)
	if !ok || len(clonedModels) != 1 {
		t.Fatalf("expected cloned []map[string]any len 1, got %T (%v)", cloned["models"], cloned["models"])
	}
	if clonedModels[0]["id"] != "m1" {
		t.Fatalf("cloned model id mutated: %v", clonedModels[0]["id"])
	}
	if got := clonedModels[0]["nestedInts"].([]int); got[0] != 1 {
		t.Fatalf("cloned []int mutated: %v", got)
	}
	nestedMap := clonedModels[0]["nestedMap"].(map[string][]string)
	if nestedMap["tags"][0] != "a" || len(nestedMap) != 1 {
		t.Fatalf("cloned map[string][]string mutated: %v", nestedMap)
	}
	if got := string(clonedModels[0]["raw"].([]byte)); got != "hello" {
		t.Fatalf("cloned []byte mutated: %q", got)
	}
	if got := clonedModels[0]["arr"].([2]string); got != [2]string{"x", "y"} {
		t.Fatalf("cloned array mismatch: %v", got)
	}
}

func TestB_P2_2_ClockSafeDurationAndRFC3339UpperBound(t *testing.T) {
	// 1. SafeDurationMS: normal values, exact boundary, MaxSafeInt, and math.MaxUint64 never overflow.
	if got := SafeDurationMS(0); got != 0 {
		t.Fatalf("SafeDurationMS(0) = %v, want 0", got)
	}
	if got := SafeDurationMS(1_500); got != 1500*time.Millisecond {
		t.Fatalf("SafeDurationMS(1500) = %v, want 1.5s", got)
	}
	wantMaxDur := time.Duration(math.MaxInt64/int64(time.Millisecond)) * time.Millisecond
	for _, huge := range []uint64{MaxSafeDurationMS, MaxSafeDurationMS + 1, MaxSafeInt, math.MaxInt64, math.MaxUint64} {
		got := SafeDurationMS(huge)
		if got <= 0 || got != wantMaxDur {
			t.Fatalf("SafeDurationMS(%d) = %v, want %v (> 0)", huge, got, wantMaxDur)
		}
	}

	// 2. DeadlineAfterMS / AddMillisISO / ISOAtMS / FormatISO cap at 9999-12-31T23:59:59.999Z
	//    so huge safe-integer timeouts (<= 9_007_199_254_740_991) round-trip through ParseISO/EpochMS
	//    and Expired NEVER falsely reports them as already expired!
	fixed := time.Date(2026, 6, 1, 12, 0, 0, 0, time.UTC)
	restore := UseClock(&fakeClock{now: fixed})
	t.Cleanup(restore)

	for _, timeoutMS := range []uint64{MaxSafeInt, MaxSafeInt - 1, math.MaxInt64, math.MaxUint64} {
		deadline := DeadlineAfterMS(timeoutMS)
		if deadline != MaxRFC3339ISO {
			t.Fatalf("DeadlineAfterMS(%d) = %q, want %q", timeoutMS, deadline, MaxRFC3339ISO)
		}
		if _, ok := ParseISO(deadline); !ok {
			t.Fatalf("ParseISO(%q) failed", deadline)
		}
		if Expired(deadline) {
			t.Fatalf("Expired(DeadlineAfterMS(%d)) = true, want false (deadline=%q)", timeoutMS, deadline)
		}
	}

	// ISOAtMS & FormatISO cap instants past 9999-12-31T23:59:59.999Z.
	if got := ISOAtMS(math.MaxInt64); got != MaxRFC3339ISO {
		t.Fatalf("ISOAtMS(MaxInt64) = %q, want %q", got, MaxRFC3339ISO)
	}
	if got := FormatISO(time.Date(12_345, 1, 2, 3, 4, 5, 0, time.UTC)); got != MaxRFC3339ISO {
		t.Fatalf("FormatISO(year 12345) = %q, want %q", got, MaxRFC3339ISO)
	}

	// Pre-epoch base + huge timeout also clamps cleanly without signed overflow.
	preEpoch := time.Date(1960, 1, 1, 0, 0, 0, 0, time.UTC)
	if got := AddMillisISO(preEpoch, MaxSafeInt); got != MaxRFC3339ISO {
		t.Fatalf("AddMillisISO(1960, MaxSafeInt) = %q, want %q", got, MaxRFC3339ISO)
	}
	if got := AddMillisISO(preEpoch, 1_000); got != "1960-01-01T00:00:01.000Z" {
		t.Fatalf("AddMillisISO(1960, 1000) = %q, want 1960-01-01T00:00:01.000Z", got)
	}
}
