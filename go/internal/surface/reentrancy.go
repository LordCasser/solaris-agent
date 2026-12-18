// Package surface implements the immutable versioned HostSurfaceSnapshot, hybrid zero-unsafe
// commit-lock reentrancy guard, generation-cached ModelDefaultsSnapshot, open BindingFallbackPolicy,
// YAML-backed agentskills.io parser & live SkillLoader, neutral 3-layer ToolPool algebra, and
// structural version-8 implementationHash engine (Layer 3).
//
// Layer 3 strictly forbids importing internal/storage, internal/llm/*, internal/runtime/*, or L5.
package surface

import (
	"context"
	"runtime"
	"strconv"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
)

type commitLockCtxKey struct{}

var (
	activeCallbackCount atomic.Int32
	callbackMu          sync.Mutex
	callbackGoroutines  = make(map[uint64]int)
)

// WithCommitLock returns a derived context carrying the private commit-lock marker so any
// reentrant UpdateSurface, SetOverrides, or bound SkillLoader.Reload fails fast with
// `409 reentrant-surface-update` in O(1).
func WithCommitLock(ctx context.Context) context.Context {
	if ctx == nil {
		ctx = context.Background()
	}
	return context.WithValue(ctx, commitLockCtxKey{}, true)
}

// WithoutCommitLock strips the commit-lock marker from ctx while preserving cancellation,
// deadline, and all unrelated context values. Always apply before invoking unlocked external
// host callbacks (resolveCredential, resolveSpawn, onBeforeSettle, onReload, tool Execute, etc.).
func WithoutCommitLock(ctx context.Context) context.Context {
	if ctx == nil {
		return context.Background()
	}
	return context.WithValue(ctx, commitLockCtxKey{}, nil)
}

// EnterCommitCallbackScope registers the current goroutine in the active synchronous callback
// scope (e.g. Custom BindingFallbackFn) so even callers that ignore ctx and pass
// context.Background() still trip CheckNotReentrant with `409 reentrant-surface-update`.
// The returned exit function is idempotent via sync.OnceFunc and MUST be deferred immediately.
func EnterCommitCallbackScope() (exit func()) {
	gid := currentGoroutineID()
	activeCallbackCount.Add(1)
	callbackMu.Lock()
	callbackGoroutines[gid]++
	callbackMu.Unlock()

	return sync.OnceFunc(func() {
		callbackMu.Lock()
		if n := callbackGoroutines[gid]; n <= 1 {
			delete(callbackGoroutines, gid)
		} else {
			callbackGoroutines[gid] = n - 1
		}
		callbackMu.Unlock()
		activeCallbackCount.Add(-1)
	})
}

// IsInCommitLock reports whether ctx carries the commit-lock marker or the calling goroutine
// is currently executing inside an active EnterCommitCallbackScope.
func IsInCommitLock(ctx context.Context) bool {
	if ctx != nil {
		if held, _ := ctx.Value(commitLockCtxKey{}).(bool); held {
			return true
		}
	}
	if activeCallbackCount.Load() > 0 {
		gid := currentGoroutineID()
		callbackMu.Lock()
		held := callbackGoroutines[gid] > 0
		callbackMu.Unlock()
		return held
	}
	return false
}

// CheckNotReentrant returns `409 reentrant-surface-update` if the caller holds a session commit
// lock via ctx (O(1) fast path) or is executing inside an active synchronous callback scope
// (zero-unsafe goroutine-ID backstop).
func CheckNotReentrant(ctx context.Context) error {
	if IsInCommitLock(ctx) {
		return errors.NewService("reentrant-surface-update", 409, "", nil)
	}
	return nil
}

// currentGoroutineID parses the current goroutine ID from a stack-allocated 64-byte runtime.Stack
// buffer with zero unsafe and zero heap allocations.
func currentGoroutineID() uint64 {
	var buf [64]byte
	n := runtime.Stack(buf[:], false)
	// Stack header is always: "goroutine <digits> [...]"
	const prefix = "goroutine "
	if n <= len(prefix) {
		return 0
	}
	for i := range len(prefix) {
		if buf[i] != prefix[i] {
			return 0
		}
	}
	end := len(prefix)
	for end < n && buf[end] >= '0' && buf[end] <= '9' {
		end++
	}
	if end == len(prefix) {
		return 0
	}
	id, err := strconv.ParseUint(string(buf[len(prefix):end]), 10, 64)
	if err != nil {
		return 0
	}
	return id
}
