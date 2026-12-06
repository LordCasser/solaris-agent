package util

import (
	"math"
	"sync"
	"sync/atomic"
	"time"
)

// ISO8601Millis is the UTC RFC 3339 millisecond timestamp layout used across persisted records.
const ISO8601Millis = "2006-01-02T15:04:05.000Z"

// MaxRFC3339ISO is the maximum RFC 3339 millisecond timestamp representable with a 4-digit year.
const MaxRFC3339ISO = "9999-12-31T23:59:59.999Z"

// MaxSafeDurationMS is the largest millisecond count representable as a non-overflowing time.Duration.
const MaxSafeDurationMS uint64 = uint64(math.MaxInt64 / int64(time.Millisecond))

var (
	maxRFC3339Time = time.Date(9999, time.December, 31, 23, 59, 59, 999_000_000, time.UTC)
	maxRFC3339MS   = maxRFC3339Time.UnixMilli()
)

// Clock supplies wall-clock timestamps and timer channels for persisted records and timeouts.
type Clock interface {
	Now() time.Time
	NowISO() string
	After(d time.Duration) <-chan time.Time
}

// SystemClock is the default Clock backed by Go's wall clock and standard timers.
type SystemClock struct{}

// Now returns the current UTC time.
func (SystemClock) Now() time.Time {
	return time.Now().UTC()
}

// NowISO returns the current UTC time formatted with millisecond precision ("...Z").
func (SystemClock) NowISO() string {
	return time.Now().UTC().Format(ISO8601Millis)
}

// After waits for duration d to elapse and then sends the current time on the returned channel.
func (SystemClock) After(d time.Duration) <-chan time.Time {
	return time.After(d)
}

type clockHolder struct {
	clock Clock
}

var currentClock atomic.Pointer[clockHolder]

func init() {
	currentClock.Store(&clockHolder{clock: SystemClock{}})
}

// CurrentClock returns the currently installed process-wide Clock.
func CurrentClock() Clock {
	if h := currentClock.Load(); h != nil && h.clock != nil {
		return h.clock
	}
	return SystemClock{}
}

// UseClock installs c as the process-wide Clock and returns an idempotent restore function
// that reinstates the previous Clock. Passing nil installs SystemClock{}.
func UseClock(c Clock) (restore func()) {
	if c == nil {
		c = SystemClock{}
	}
	prev := currentClock.Swap(&clockHolder{clock: c})
	var once sync.Once
	return func() {
		once.Do(func() {
			if prev == nil || prev.clock == nil {
				currentClock.Store(&clockHolder{clock: SystemClock{}})
				return
			}
			currentClock.Store(prev)
		})
	}
}

// NowISO returns the current UTC RFC 3339 millisecond timestamp from CurrentClock().
func NowISO() string {
	return CurrentClock().NowISO()
}

// NowMS returns the current UTC Unix epoch milliseconds from CurrentClock().
func NowMS() int64 {
	return CurrentClock().Now().UnixMilli()
}

// SafeDurationMS converts a millisecond count into time.Duration without int64 overflow,
// clamping values above math.MaxInt64/int64(time.Millisecond) to that maximum millisecond duration.
func SafeDurationMS(ms uint64) time.Duration {
	if ms >= MaxSafeDurationMS {
		return time.Duration(MaxSafeDurationMS) * time.Millisecond
	}
	return time.Duration(ms) * time.Millisecond
}

// FormatISO formats t as a UTC RFC 3339 millisecond string, capping instants beyond
// 9999-12-31T23:59:59.999Z so formatted timestamps always parse cleanly as RFC 3339.
func FormatISO(t time.Time) string {
	utc := t.UTC()
	if utc.After(maxRFC3339Time) {
		return MaxRFC3339ISO
	}
	return utc.Format(ISO8601Millis)
}

// ISOAtMS converts Unix epoch milliseconds into a UTC RFC 3339 millisecond string,
// capping instants beyond 9999-12-31T23:59:59.999Z to MaxRFC3339ISO.
func ISOAtMS(ms int64) string {
	if ms >= maxRFC3339MS {
		return MaxRFC3339ISO
	}
	return time.UnixMilli(ms).UTC().Format(ISO8601Millis)
}

// ParseISO parses an RFC 3339 timestamp string into UTC time.Time.
func ParseISO(s string) (time.Time, bool) {
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t.UTC(), true
}

// EpochMS parses an RFC 3339 timestamp into Unix epoch milliseconds.
func EpochMS(s string) (int64, bool) {
	t, ok := ParseISO(s)
	if !ok {
		return 0, false
	}
	return t.UnixMilli(), true
}

// AddMillisISO returns an ISO-8601 UTC timestamp ms milliseconds after base, capping
// overflow and timestamps beyond 9999-12-31T23:59:59.999Z to MaxRFC3339ISO so huge
// safe-integer timeouts never emit >4-digit years that RFC 3339 parsers reject.
func AddMillisISO(base time.Time, ms uint64) string {
	baseMS := base.UTC().UnixMilli()
	if baseMS >= maxRFC3339MS {
		return MaxRFC3339ISO
	}
	if baseMS >= 0 {
		remaining := uint64(maxRFC3339MS - baseMS)
		if ms >= remaining {
			return MaxRFC3339ISO
		}
		return ISOAtMS(baseMS + int64(ms))
	}
	// baseMS < 0: avoid signed overflow even for math.MinInt64.
	distToZero := uint64(-(baseMS + 1)) + 1
	if ms >= distToZero {
		afterZero := ms - distToZero
		if afterZero >= uint64(maxRFC3339MS) {
			return MaxRFC3339ISO
		}
		return ISOAtMS(int64(afterZero))
	}
	return ISOAtMS(baseMS + int64(ms))
}

// DeadlineAfterMS returns an ISO-8601 UTC deadline ms milliseconds after CurrentClock().Now(),
// capped at 9999-12-31T23:59:59.999Z so huge safe-integer timeouts remain valid RFC 3339.
func DeadlineAfterMS(ms uint64) string {
	return AddMillisISO(CurrentClock().Now(), ms)
}

// Expired reports whether a non-empty persisted ISO-8601 deadline has been reached or is unparsable.
// An empty deadline string is treated as "no deadline" (false).
func Expired(deadline string) bool {
	if deadline == "" {
		return false
	}
	ms, ok := EpochMS(deadline)
	if !ok {
		return true
	}
	return ms <= NowMS()
}
