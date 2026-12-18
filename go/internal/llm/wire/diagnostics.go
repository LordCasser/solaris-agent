package wire

import (
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

// TransportDiagnostic is one bounded, prose-free transport failure diagnostic record.
type TransportDiagnostic struct {
	Source    string
	ElapsedMS uint64
	Bytes     *uint64
	Status    *uint16
}

// TransportDiagnosticSink receives structured transport diagnostics when explicitly installed.
// The default sink is a pure no-op and NEVER writes to stderr or stdout.
type TransportDiagnosticSink func(TransportDiagnostic)

type diagnosticSinkHolder struct {
	fn TransportDiagnosticSink
}

var (
	transportDiagnosticSink  atomic.Pointer[diagnosticSinkHolder]
	transportDiagnosticBuilt atomic.Uint64
)

// SetTransportDiagnosticSink installs an optional process-wide sink (for tests or observers)
// and returns an idempotent restore function. Passing nil restores the default no-op sink.
func SetTransportDiagnosticSink(fn TransportDiagnosticSink) func() {
	var next *diagnosticSinkHolder
	if fn != nil {
		next = &diagnosticSinkHolder{fn: fn}
	}
	prev := transportDiagnosticSink.Swap(next)
	var once sync.Once
	return func() {
		once.Do(func() {
			transportDiagnosticSink.Store(prev)
		})
	}
}

// TransportDiagnosticsBuilt returns the count of bounded transport diagnostics constructed.
func TransportDiagnosticsBuilt() uint64 {
	return transportDiagnosticBuilt.Load()
}

// ClampElapsedMS computes elapsed milliseconds since started, clamped to `[0, MaxDiagnosticElapsedMS]`.
func ClampElapsedMS(started time.Time) uint64 {
	d := time.Since(started)
	if d <= 0 {
		return 0
	}
	ms := uint64(d / time.Millisecond)
	return min(ms, errors.MaxDiagnosticElapsedMS)
}

// ClampBytes clamps a raw wire byte count to `[0, MaxDiagnosticBytes]`.
func ClampBytes(n uint64) uint64 {
	return min(n, errors.MaxDiagnosticBytes)
}

// AttachTransportError builds a retryable `transport` *errors.ModelError with bounded
// `details.transport` sanitized through errors.PublicDiagnostics. Default sink is a pure no-op (zero stderr).
func AttachTransportError(source string, started time.Time, countedBytes *uint64, status *int) *errors.ModelError {
	return attachTransportError(source, started, countedBytes, status, nil)
}

func attachTransportError(source string, started time.Time, countedBytes *uint64, status *int, upstream map[string]any) *errors.ModelError {
	if !slices.Contains(errors.TransportSources, source) {
		return errors.NewModel("transport", true, "", nil)
	}
	elapsedMS := ClampElapsedMS(started)
	raw := map[string]any{
		"source":    source,
		"elapsedMs": elapsedMS,
	}
	var diag TransportDiagnostic
	diag.Source = source
	diag.ElapsedMS = elapsedMS

	if countedBytes != nil {
		b := ClampBytes(*countedBytes)
		raw["bytes"] = b
		diag.Bytes = &b
	}
	if status != nil && slices.Contains(errors.StatusSources, source) && *status >= 500 && *status <= 599 {
		st := uint16(*status)
		raw["status"] = uint64(st)
		diag.Status = &st
	}

	rawDetails := map[string]any{"transport": raw}
	if len(upstream) > 0 {
		rawDetails["upstream"] = upstream
	}
	sanitized := errors.PublicDiagnostics("transport", rawDetails)
	if sanitized != nil {
		transportDiagnosticBuilt.Add(1)
		deliverTransportDiagnostic(diag)
	}
	return errors.NewModel("transport", true, "", sanitized)
}

func deliverTransportDiagnostic(diag TransportDiagnostic) {
	h := transportDiagnosticSink.Load()
	if h == nil || h.fn == nil {
		return
	}
	defer func() {
		_ = recover()
	}()
	h.fn(diag)
}

// IncompleteStreamError builds a retryable `incomplete-stream` *errors.ModelError with bounded `{elapsedMs, bytes?}`.
func IncompleteStreamError(started time.Time, countedBytes *uint64) *errors.ModelError {
	raw := map[string]any{
		"elapsedMs": ClampElapsedMS(started),
	}
	if countedBytes != nil {
		raw["bytes"] = ClampBytes(*countedBytes)
	}
	sanitized := errors.PublicDiagnostics("incomplete-stream", raw)
	return errors.NewModel("incomplete-stream", true, "", sanitized)
}

// StreamIdleTimeoutError builds a retryable `stream-idle-timeout` *errors.ModelError with bounded `{limit, elapsedMs}`.
func StreamIdleTimeoutError(limitMS uint64, started time.Time) *errors.ModelError {
	clampedLimit := min(max(limitMS, 1), errors.MaxDiagnosticElapsedMS)
	raw := map[string]any{
		"limit":     clampedLimit,
		"elapsedMs": ClampElapsedMS(started),
	}
	sanitized := errors.PublicDiagnostics("stream-idle-timeout", raw)
	return errors.NewModel("stream-idle-timeout", true, "", sanitized)
}

// ParseRetryAfterMS parses an HTTP `Retry-After` header value into bounded milliseconds `[0, 300_000]`.
//
// Supports:
//   - Non-negative ASCII delta-seconds (`^\d+$`), saturating huge values to `300_000` ms.
//   - Strict RFC 7231 IMF-fixdate (`Day, DD Mon YYYY HH:MM:SS GMT`, strict leap-year calendar, GMT-only;
//     valid past dates return `(0, true)`).
//
// Returns `(0, false)` when empty or malformed.
func ParseRetryAfterMS(raw string, nowMS int64) (uint64, bool) {
	trimmed := strings.Trim(raw, " \t")
	if trimmed == "" {
		return 0, false
	}
	if isAllASCIIDigits(trimmed) {
		var secs uint64
		maxSecs := errors.MaxRetryAfterMS / 1000
		for i := range len(trimmed) {
			digit := uint64(trimmed[i] - '0')
			if secs > maxSecs {
				return errors.MaxRetryAfterMS, true
			}
			secs = secs*10 + digit
			if secs >= maxSecs {
				return errors.MaxRetryAfterMS, true
			}
		}
		return min(secs*1000, errors.MaxRetryAfterMS), true
	}
	targetMS, ok := parseIMFFixdateEpochMS(trimmed)
	if !ok {
		return 0, false
	}
	if targetMS <= nowMS {
		return 0, true
	}
	diff := uint64(targetMS - nowMS)
	return min(diff, errors.MaxRetryAfterMS), true
}

func isAllASCIIDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

func parseTwoDigits(s string) (int, bool) {
	if len(s) != 2 || s[0] < '0' || s[0] > '9' || s[1] < '0' || s[1] > '9' {
		return 0, false
	}
	return int(s[0]-'0')*10 + int(s[1]-'0'), true
}

func parseFourDigits(s string) (int64, bool) {
	if len(s) != 4 {
		return 0, false
	}
	var val int64
	for i := range 4 {
		if s[i] < '0' || s[i] > '9' {
			return 0, false
		}
		val = val*10 + int64(s[i]-'0')
	}
	return val, true
}

func isLeapYear(year int64) bool {
	return (year%4 == 0 && year%100 != 0) || (year%400 == 0)
}

func daysInMonth(year int64, month int) int {
	switch month {
	case 1, 3, 5, 7, 8, 10, 12:
		return 31
	case 4, 6, 9, 11:
		return 30
	case 2:
		if isLeapYear(year) {
			return 29
		}
		return 28
	default:
		return 0
	}
}

// daysFromCivil computes Howard Hinnant's exact civil date to Unix days since 1970-01-01.
func daysFromCivil(year int64, month, day int) int64 {
	y := year
	if month <= 2 {
		y--
	}
	var era int64
	if y >= 0 {
		era = y / 400
	} else {
		era = (y - 399) / 400
	}
	yoe := y - era*400
	m := int64(month)
	var mAdj int64
	if m > 2 {
		mAdj = m - 3
	} else {
		mAdj = m + 9
	}
	doy := (153*mAdj+2)/5 + int64(day) - 1
	doe := yoe*365 + yoe/4 - yoe/100 + doy
	return era*146_097 + doe - 719_468
}

// parseIMFFixdateEpochMS strictly parses RFC 7231 IMF-fixdate (`Day, DD Mon YYYY HH:MM:SS GMT`).
func parseIMFFixdateEpochMS(s string) (int64, bool) {
	if len(s) != 29 {
		return 0, false
	}
	switch s[0:3] {
	case "Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun":
	default:
		return 0, false
	}
	if s[3:5] != ", " || s[7] != ' ' || s[11] != ' ' || s[16] != ' ' ||
		s[19] != ':' || s[22] != ':' || s[25:29] != " GMT" {
		return 0, false
	}
	day, ok := parseTwoDigits(s[5:7])
	if !ok {
		return 0, false
	}
	var month int
	switch s[8:11] {
	case "Jan":
		month = 1
	case "Feb":
		month = 2
	case "Mar":
		month = 3
	case "Apr":
		month = 4
	case "May":
		month = 5
	case "Jun":
		month = 6
	case "Jul":
		month = 7
	case "Aug":
		month = 8
	case "Sep":
		month = 9
	case "Oct":
		month = 10
	case "Nov":
		month = 11
	case "Dec":
		month = 12
	default:
		return 0, false
	}
	year, ok := parseFourDigits(s[12:16])
	if !ok {
		return 0, false
	}
	hour, ok := parseTwoDigits(s[17:19])
	if !ok || hour > 23 {
		return 0, false
	}
	minute, ok := parseTwoDigits(s[20:22])
	if !ok || minute > 59 {
		return 0, false
	}
	second, ok := parseTwoDigits(s[23:25])
	if !ok || second > 59 {
		return 0, false
	}
	if day < 1 || day > daysInMonth(year, month) {
		return 0, false
	}
	days := daysFromCivil(year, month, day)
	secs := days*86_400 + int64(hour)*3600 + int64(minute)*60 + int64(second)
	return secs * 1000, true
}
