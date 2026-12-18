package scheduler

import (
	"cmp"
	"context"
	stderrors "errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

const (
	// BackgroundTaskToolName is the canonical reserved name of the on-demand background_task tool.
	BackgroundTaskToolName = "background_task"
	// DefaultMaxBackgroundTasks is the default per-session concurrent background task cap.
	DefaultMaxBackgroundTasks = 8
	// DefaultBackgroundWaitTimeoutMS is the default timeout for `background_task` `wait`.
	DefaultBackgroundWaitTimeoutMS uint64 = 30_000
	// MaxBackgroundProgressChars caps progress summaries pushed via ReportProgress (512 codepoints).
	MaxBackgroundProgressChars = 512

	// maxBackgroundDurationMS caps millisecond-to-time.Duration conversions to prevent int64 overflow.
	maxBackgroundDurationMS uint64 = uint64(math.MaxInt64 / int64(time.Millisecond))
)

var maxBackgroundRFC3339 = time.Date(9999, time.December, 31, 23, 59, 59, 999_000_000, time.UTC)

func clampMSDuration(ms uint64) time.Duration {
	if ms >= maxBackgroundDurationMS {
		return time.Duration(maxBackgroundDurationMS) * time.Millisecond
	}
	return time.Duration(ms) * time.Millisecond
}

func safeBackgroundExpiresAt(nowTime time.Time, lifeMS uint64) string {
	d := clampMSDuration(lifeMS)
	exp := nowTime.UTC().Add(d)
	if exp.After(maxBackgroundRFC3339) {
		exp = maxBackgroundRFC3339
	}
	return util.FormatISO(exp)
}

// BackgroundTaskStatus is the observable lifecycle status of a managed background task.
type BackgroundTaskStatus string

const (
	BackgroundStatusRunning   BackgroundTaskStatus = "running"
	BackgroundStatusSucceeded BackgroundTaskStatus = "succeeded"
	BackgroundStatusFailed    BackgroundTaskStatus = "failed"
	BackgroundStatusCancelled BackgroundTaskStatus = "cancelled"
	BackgroundStatusTimedOut  BackgroundTaskStatus = "timed_out"
)

// ForegroundOutcomeKind classifies how a foreground wait concluded.
type ForegroundOutcomeKind string

const (
	ForegroundFinished  ForegroundOutcomeKind = "finished"
	ForegroundReady     ForegroundOutcomeKind = "ready"
	ForegroundHandoff   ForegroundOutcomeKind = "handoff"
	ForegroundFailed    ForegroundOutcomeKind = "failed"
	ForegroundCancelled ForegroundOutcomeKind = "cancelled"
)

// ForegroundOutcome is returned by StartedBackground.WaitForeground.
type ForegroundOutcome struct {
	Kind    ForegroundOutcomeKind
	Value   any
	Code    string
	Message string
	Err     error
}

// BackgroundWorkContext is supplied to a background tool's execution function.
type BackgroundWorkContext struct {
	Ctx            context.Context
	ExpiresAt      string
	ReportProgress func(summary string)
	// Ready is non-nil only for `kind == "service"` tools and signals startup readiness.
	Ready func(value any)
}

// BackgroundWorkFn is the host work executed by BackgroundTaskManager.Start.
type BackgroundWorkFn func(bgCtx BackgroundWorkContext) (any, error)

// BackgroundStartRequest configures starting one managed background or service tool task.
type BackgroundStartRequest struct {
	TaskID              string
	ConversationID      string
	TurnID              string
	ToolName            string
	AllowDetach         bool
	ForegroundTimeoutMS uint64
	MaxLifetimeMS       uint64
	Kind                string // "" or "service"
	OnProgress          func(summary string)
	Work                BackgroundWorkFn
}

// StartedBackground is the start handle returned by BackgroundTaskManager.Start.
type StartedBackground struct {
	TaskID    string
	ExpiresAt string
	waitFG    func(ctx context.Context) ForegroundOutcome
	publish   func()
}

// WaitForeground waits up to the task's foregroundTimeoutMs for completion, service readiness,
// foreground handoff, or caller context cancellation.
func (sb *StartedBackground) WaitForeground(ctx context.Context) ForegroundOutcome {
	return sb.waitFG(ctx)
}

// Publish marks the task visible to `background_task` (`list`, `status`, `wait`, `stop`/`cancel`, `detach`).
func (sb *StartedBackground) Publish() {
	sb.publish()
}

// ResolveMaxBackgroundTasks resolves the effective concurrent background task cap from Profile options.
func ResolveMaxBackgroundTasks(opts *definitions.BackgroundOptions) int {
	if opts == nil || opts.MaxTasks == nil || *opts.MaxTasks < 1 {
		return DefaultMaxBackgroundTasks
	}
	return *opts.MaxTasks
}

// ResolveToolBackgroundPolicy resolves effective foregroundTimeoutMs, maxLifetimeMs, allowDetach,
// and kind from a ToolBackground declaration and optional Profile BackgroundOptions.
func ResolveToolBackgroundPolicy(toolBG *definitions.ToolBackground, profileBG *definitions.BackgroundOptions) (fgMS, lifeMS uint64, allowDetach bool, kind string) {
	fgMS = definitions.DefaultToolForegroundTimeoutMS
	lifeMS = definitions.DefaultToolMaxLifetimeMS
	if toolBG == nil {
		return fgMS, lifeMS, false, ""
	}
	if toolBG.ForegroundTimeoutMS != nil && *toolBG.ForegroundTimeoutMS > 0 {
		fgMS = *toolBG.ForegroundTimeoutMS
	}
	if toolBG.MaxLifetimeMS != nil && *toolBG.MaxLifetimeMS > 0 {
		lifeMS = *toolBG.MaxLifetimeMS
	}
	toolAllow := toolBG.AllowDetach != nil && *toolBG.AllowDetach
	profileAllow := profileBG == nil || profileBG.AllowDetach == nil || *profileBG.AllowDetach
	allowDetach = toolAllow && profileAllow
	kind = toolBG.Kind
	return fgMS, lifeMS, allowDetach, kind
}

type backgroundTask struct {
	taskID         string
	conversationID string
	turnID         string
	toolName       string
	allowDetach    bool
	kind           string
	expiresAt      string
	createdAt      string

	status       BackgroundTaskStatus
	published    bool
	detached     bool
	progress     string
	progressSeq  uint64
	hasResult    bool
	resultValue  any
	errorCode    string
	errorMessage string
	hasReady     bool
	readyValue   any
	done         bool
	aborted      bool

	cancel     context.CancelCauseFunc
	doneCh     chan struct{}
	abortHooks []func()
}

func (t *backgroundTask) viewLocked() map[string]any {
	item := map[string]any{
		"taskId":    t.taskID,
		"toolName":  t.toolName,
		"status":    string(t.status),
		"detached":  t.detached,
		"createdAt": t.createdAt,
		"expiresAt": t.expiresAt,
	}
	if t.progress != "" {
		item["progress"] = t.progress
	}
	if t.status == BackgroundStatusSucceeded && t.hasResult {
		item["result"] = util.DeepCloneJSON(t.resultValue)
	} else if t.errorCode != "" {
		errObj := map[string]any{"code": t.errorCode}
		if t.errorMessage != "" {
			errObj["message"] = t.errorMessage
		}
		item["error"] = errObj
	}
	return item
}

// BackgroundManagerOption configures a BackgroundTaskManager.
type BackgroundManagerOption func(*BackgroundTaskManager)

// WithBackgroundClock installs an injectable util.Clock on BackgroundTaskManager.
func WithBackgroundClock(c util.Clock) BackgroundManagerOption {
	return func(m *BackgroundTaskManager) {
		m.clock = c
	}
}

// BackgroundTaskManager manages bounded detached/long-running tool tasks for one Session,
// with cancel-safe per-conversation shutdown, late-registration abort safety, and DrainAll.
type BackgroundTaskManager struct {
	maxTasks int
	clock    util.Clock
	notify   *Broadcaster

	mu            sync.Mutex
	closed        bool
	tasks         map[string]*backgroundTask
	stoppingConvs map[string]int
	draining      []<-chan struct{}

	wg sync.WaitGroup

	// testBeforeSpawnHook is an optional unexported test seam used by race tests to simulate
	// late-arriving handle registration interleaving with StopConversations / DrainAll.
	testBeforeSpawnHook func(taskID string)
}

// NewBackgroundTaskManager creates a bounded BackgroundTaskManager capped at maxTasks
// (defaults to DefaultMaxBackgroundTasks when maxTasks <= 0).
func NewBackgroundTaskManager(maxTasks int, opts ...BackgroundManagerOption) *BackgroundTaskManager {
	if maxTasks <= 0 {
		maxTasks = DefaultMaxBackgroundTasks
	}
	m := &BackgroundTaskManager{
		maxTasks:      maxTasks,
		notify:        NewBroadcaster(),
		tasks:         make(map[string]*backgroundTask),
		stoppingConvs: make(map[string]int),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(m)
		}
	}
	return m
}

func (m *BackgroundTaskManager) effectiveClock() util.Clock {
	if m.clock != nil {
		return m.clock
	}
	return util.CurrentClock()
}

// MaxTasks returns the configured concurrent background task limit.
func (m *BackgroundTaskManager) MaxTasks() int { return m.maxTasks }

// ActiveCount returns the number of currently running background tasks across all conversations.
func (m *BackgroundTaskManager) ActiveCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()
	n := 0
	for _, t := range m.tasks {
		if t.status == BackgroundStatusRunning {
			n++
		}
	}
	return n
}

// HasActiveForConversation reports whether cid has any currently running background task
// (including detached tasks). Used by ToolPool to keep `background_task` mounted while detached
// tasks remain alive.
func (m *BackgroundTaskManager) HasActiveForConversation(cid string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, t := range m.tasks {
		if t.conversationID == cid && t.status == BackgroundStatusRunning {
			return true
		}
	}
	return false
}

// Start reserves a bounded background task slot and spawns the task goroutine.
//
// Returns:
//   - `503 session-closed` if DrainAll has already closed the manager;
//   - `499 cancelled` if ConversationID is concurrently being stopped via StopConversations;
//   - `429 background-capacity` if maxTasks active tasks are already running or taskID collides;
//   - `400 invalid-arguments` if taskID, conversationID, or Work is missing.
func (m *BackgroundTaskManager) Start(req BackgroundStartRequest) (*StartedBackground, error) {
	if req.TaskID == "" || req.ConversationID == "" || req.Work == nil {
		return nil, errors.NewService("invalid-arguments", 400, "missing taskId, conversationId, or work", nil)
	}
	fgMS := req.ForegroundTimeoutMS
	if fgMS == 0 {
		fgMS = definitions.DefaultToolForegroundTimeoutMS
	}
	lifeMS := req.MaxLifetimeMS
	if lifeMS == 0 {
		lifeMS = definitions.DefaultToolMaxLifetimeMS
	}

	clock := m.effectiveClock()
	nowTime := clock.Now()
	createdAt := util.FormatISO(nowTime)
	expiresAt := safeBackgroundExpiresAt(nowTime, lifeMS)

	taskCtx, taskCancel := context.WithCancelCause(context.Background())
	doneCh := make(chan struct{})

	m.mu.Lock()
	if m.closed {
		m.mu.Unlock()
		taskCancel(nil)
		close(doneCh)
		return nil, errors.NewService("session-closed", 503, "background task manager closed", nil)
	}
	if m.stoppingConvs[req.ConversationID] > 0 {
		m.mu.Unlock()
		taskCancel(nil)
		close(doneCh)
		return nil, errors.NewService("cancelled", 499, "conversation is stopping", map[string]any{"conversationId": req.ConversationID})
	}
	active := 0
	for _, existing := range m.tasks {
		if existing.status == BackgroundStatusRunning {
			active++
		}
	}
	if _, dup := m.tasks[req.TaskID]; dup || active >= m.maxTasks {
		m.mu.Unlock()
		taskCancel(nil)
		close(doneCh)
		return nil, errors.NewService("background-capacity", 429, "background task capacity reached", map[string]any{
			"maxTasks": m.maxTasks,
		})
	}

	task := &backgroundTask{
		taskID:         req.TaskID,
		conversationID: req.ConversationID,
		turnID:         req.TurnID,
		toolName:       req.ToolName,
		allowDetach:    req.AllowDetach,
		kind:           req.Kind,
		expiresAt:      expiresAt,
		createdAt:      createdAt,
		status:         BackgroundStatusRunning,
		cancel:         taskCancel,
		doneCh:         doneCh,
	}
	m.tasks[req.TaskID] = task
	hook := m.testBeforeSpawnHook
	// Increment WaitGroup under mu so DrainAll cannot race wg.Wait with wg.Add.
	m.wg.Add(1)
	m.mu.Unlock()

	if hook != nil {
		hook(req.TaskID)
	}

	reportProgress := func(summary string) {
		truncated := util.TruncateUTF8Codepoints(summary, MaxBackgroundProgressChars)
		shouldEmit := false
		m.mu.Lock()
		if cur, ok := m.tasks[req.TaskID]; ok && cur == task && cur.status == BackgroundStatusRunning {
			cur.progress = truncated
			cur.progressSeq++
			shouldEmit = true
		}
		m.mu.Unlock()
		if shouldEmit {
			m.notify.Broadcast()
			if req.OnProgress != nil {
				func() {
					defer func() { _ = recover() }()
					req.OnProgress(truncated)
				}()
			}
		}
	}

	var readyFn func(value any)
	if req.Kind == "service" {
		readyFn = func(value any) {
			cloned := util.DeepCloneJSON(value)
			changed := false
			m.mu.Lock()
			if cur, ok := m.tasks[req.TaskID]; ok && cur == task && cur.status == BackgroundStatusRunning && !cur.hasReady {
				cur.hasReady = true
				cur.readyValue = cloned
				changed = true
			}
			m.mu.Unlock()
			if changed {
				m.notify.Broadcast()
			}
		}
	}

	go func() {
		defer close(doneCh)
		defer m.wg.Done()
		defer taskCancel(nil)

		// If cancelled/removed before entering Work, finalize cleanly without invoking host Work.
		if taskCtx.Err() != nil {
			m.finalizeTask(task, nil, errors.NewService("cancelled", 499, "Background task was cancelled.", nil), false, true)
			return
		}

		// Bound task lifetime via injectable Clock without leaking any watchdog goroutine.
		lifeCtx, lifeCancel := context.WithCancelCause(taskCtx)
		workDone := make(chan struct{})
		watchDone := make(chan struct{})
		errLifetime := errors.NewService("tool-timeout", 408, "Background task exceeded maxLifetimeMs.", nil)

		go func() {
			defer close(watchDone)
			timerCh := clock.After(clampMSDuration(lifeMS))
			select {
			case <-timerCh:
				lifeCancel(errLifetime)
			case <-workDone:
			case <-taskCtx.Done():
			}
		}()

		var val any
		var workErr error
		func() {
			defer func() {
				if r := recover(); r != nil {
					workErr = errors.NewService("tool-error", 500, fmt.Sprintf("Background tool panicked: %v", r), nil)
				}
			}()
			val, workErr = req.Work(BackgroundWorkContext{
				Ctx:            lifeCtx,
				ExpiresAt:      expiresAt,
				ReportProgress: reportProgress,
				Ready:          readyFn,
			})
		}()

		close(workDone)
		<-watchDone
		lifeCancel(nil)

		cause := context.Cause(lifeCtx)
		timedOut := stderrors.Is(cause, errLifetime)
		cancelled := !timedOut && taskCtx.Err() != nil
		m.finalizeTask(task, val, workErr, timedOut, cancelled)
	}()

	waitFG := func(ctx context.Context) ForegroundOutcome {
		if ctx == nil {
			ctx = context.Background()
		}
		fgTimer := clock.After(clampMSDuration(fgMS))
		for {
			notifyCh := m.notify.WaitChan()

			m.mu.Lock()
			cur, exists := m.tasks[req.TaskID]
			if !exists || cur != task {
				// Task was cancelled/removed (e.g. StopConversations or CancelTask).
				status := task.status
				code := task.errorCode
				msg := task.errorMessage
				m.mu.Unlock()
				if status == BackgroundStatusCancelled || code == "cancelled" {
					return ForegroundOutcome{Kind: ForegroundCancelled, Code: "cancelled", Message: cmp.Or(msg, "Background task was cancelled.")}
				}
				return ForegroundOutcome{Kind: ForegroundFailed, Code: cmp.Or(code, "cancelled"), Message: cmp.Or(msg, "Background task vanished.")}
			}
			if cur.done {
				if cur.status == BackgroundStatusSucceeded {
					res := util.DeepCloneJSON(cur.resultValue)
					m.mu.Unlock()
					return ForegroundOutcome{Kind: ForegroundFinished, Value: res}
				}
				code := cmp.Or(cur.errorCode, "tool-error")
				msg := cmp.Or(cur.errorMessage, "Background task failed.")
				m.mu.Unlock()
				if code == "cancelled" {
					return ForegroundOutcome{Kind: ForegroundCancelled, Code: code, Message: msg}
				}
				return ForegroundOutcome{Kind: ForegroundFailed, Code: code, Message: msg}
			}
			if cur.hasReady {
				rv := util.DeepCloneJSON(cur.readyValue)
				m.mu.Unlock()
				return ForegroundOutcome{Kind: ForegroundReady, Value: rv}
			}
			m.mu.Unlock()

			select {
			case <-ctx.Done():
				return ForegroundOutcome{Kind: ForegroundCancelled, Code: "cancelled", Message: ctx.Err().Error(), Err: ctx.Err()}
			case <-fgTimer:
				m.mu.Lock()
				if cur, ok := m.tasks[req.TaskID]; ok && cur == task {
					if cur.done {
						if cur.status == BackgroundStatusSucceeded {
							res := util.DeepCloneJSON(cur.resultValue)
							m.mu.Unlock()
							return ForegroundOutcome{Kind: ForegroundFinished, Value: res}
						}
						code := cmp.Or(cur.errorCode, "tool-error")
						msg := cmp.Or(cur.errorMessage, "Background task failed.")
						m.mu.Unlock()
						if code == "cancelled" {
							return ForegroundOutcome{Kind: ForegroundCancelled, Code: code, Message: msg}
						}
						return ForegroundOutcome{Kind: ForegroundFailed, Code: code, Message: msg}
					}
					if cur.hasReady {
						rv := util.DeepCloneJSON(cur.readyValue)
						m.mu.Unlock()
						return ForegroundOutcome{Kind: ForegroundReady, Value: rv}
					}
				}
				m.mu.Unlock()
				return ForegroundOutcome{Kind: ForegroundHandoff}
			case <-notifyCh:
			}
		}
	}

	publish := func() {
		changed := false
		m.mu.Lock()
		if cur, ok := m.tasks[req.TaskID]; ok && cur == task && !cur.published {
			cur.published = true
			changed = true
		}
		m.mu.Unlock()
		if changed {
			m.notify.Broadcast()
		}
	}

	return &StartedBackground{
		TaskID:    req.TaskID,
		ExpiresAt: expiresAt,
		waitFG:    waitFG,
		publish:   publish,
	}, nil
}

// RegisterHandle attaches a late-arriving abort hook (e.g. a subprocess or connection closer)
// to an active background task. If the task has already been aborted, removed by StopConversations,
// finished, or the manager is closed, abortFn is invoked immediately outside locks and false is returned.
func (m *BackgroundTaskManager) RegisterHandle(taskID string, abortFn func()) bool {
	if abortFn == nil {
		return false
	}
	m.mu.Lock()
	t, ok := m.tasks[taskID]
	if m.closed || !ok || t.done || t.aborted {
		m.mu.Unlock()
		safeInvokeHook(abortFn)
		return false
	}
	t.abortHooks = append(t.abortHooks, abortFn)
	m.mu.Unlock()
	return true
}

func (m *BackgroundTaskManager) finalizeTask(task *backgroundTask, val any, workErr error, timedOut, cancelled bool) {
	m.mu.Lock()
	if !task.done {
		switch {
		case timedOut:
			task.status = BackgroundStatusTimedOut
			task.errorCode = "tool-timeout"
			task.errorMessage = "Background task exceeded maxLifetimeMs."
		case cancelled || task.aborted:
			task.status = BackgroundStatusCancelled
			task.errorCode = "cancelled"
			task.errorMessage = "Background task was cancelled."
		case workErr != nil:
			if se, ok := errors.AsServiceError(workErr); ok {
				if se.Code == "cancelled" {
					task.status = BackgroundStatusCancelled
				} else {
					task.status = BackgroundStatusFailed
				}
				task.errorCode = se.Code
				task.errorMessage = cmp.Or(se.Message, "Background tool failed.")
			} else if stderrors.Is(workErr, context.Canceled) {
				task.status = BackgroundStatusCancelled
				task.errorCode = "cancelled"
				task.errorMessage = "Background task was cancelled."
			} else if stderrors.Is(workErr, context.DeadlineExceeded) {
				task.status = BackgroundStatusTimedOut
				task.errorCode = "tool-timeout"
				task.errorMessage = "Background task exceeded maxLifetimeMs."
			} else {
				task.status = BackgroundStatusFailed
				task.errorCode = "tool-error"
				task.errorMessage = cmp.Or(workErr.Error(), "Background tool failed.")
			}
		default:
			task.status = BackgroundStatusSucceeded
			task.hasResult = true
			task.resultValue = util.DeepCloneJSON(val)
		}
		task.done = true
	}
	m.mu.Unlock()
	m.notify.Broadcast()
}

// CancelTask cancels, removes, and drains a single task (used for foreground-aborted cleanup
// so capacity slots never leak).
func (m *BackgroundTaskManager) CancelTask(ctx context.Context, taskID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var cancelFn context.CancelCauseFunc
	var abortHooks []func()
	var doneCh <-chan struct{}

	m.mu.Lock()
	if t, ok := m.tasks[taskID]; ok {
		delete(m.tasks, taskID)
		t.aborted = true
		cancelFn = t.cancel
		abortHooks = slices.Clone(t.abortHooks)
		t.abortHooks = nil
		doneCh = t.doneCh
		m.draining = append(m.draining, doneCh)
	}
	m.mu.Unlock()

	cancelErr := errors.NewService("cancelled", 499, "Background task cancelled.", nil)
	if cancelFn != nil {
		cancelFn(cancelErr)
	}
	for _, hook := range abortHooks {
		safeInvokeHook(hook)
	}
	m.notify.Broadcast()

	if doneCh == nil {
		return nil
	}
	select {
	case <-doneCh:
		m.compactDraining()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// StopTurn cancels, removes, and drains all non-detached tasks belonging to (cid, turnID) so
// subsequent turns' default list/wait calls never observe leaked tasks from prior turns.
// Detached tasks continue running under their own maxLifetimeMs.
func (m *BackgroundTaskManager) StopTurn(ctx context.Context, cid, turnID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	var cancels []context.CancelCauseFunc
	var abortHooks []func()
	var dones []<-chan struct{}

	m.mu.Lock()
	for id, t := range m.tasks {
		if t.conversationID == cid && t.turnID == turnID && !t.detached {
			delete(m.tasks, id)
			t.aborted = true
			cancels = append(cancels, t.cancel)
			abortHooks = append(abortHooks, t.abortHooks...)
			t.abortHooks = nil
			dones = append(dones, t.doneCh)
			m.draining = append(m.draining, t.doneCh)
		}
	}
	m.mu.Unlock()

	cancelErr := errors.NewService("cancelled", 499, "Turn stopped.", nil)
	for _, c := range cancels {
		c(cancelErr)
	}
	for _, hook := range abortHooks {
		safeInvokeHook(hook)
	}
	if len(dones) > 0 {
		m.notify.Broadcast()
	}

	err := m.waitDones(ctx, dones)
	m.compactDraining()
	return err
}

// StopConversation cancel-safely stops, removes, and drains ALL background tasks
// (including detached tasks) owned by cid.
func (m *BackgroundTaskManager) StopConversation(ctx context.Context, cid string) error {
	return m.StopConversations(ctx, []string{cid})
}

// StopConversations cancel-safely stops, removes, and drains ALL background tasks
// (including detached tasks) across cids.
//
// Removal from m.tasks, stoppingConvs gating, context cancellation, abort hook invocation,
// draining-queue tracking, and waiter broadcast ALL occur synchronously BEFORE waiting,
// so cancelling ctx early NEVER leaks un-aborted tasks and DrainAll still drains them cleanly.
func (m *BackgroundTaskManager) StopConversations(ctx context.Context, cids []string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if len(cids) == 0 {
		return nil
	}

	cidSet := make(map[string]struct{}, len(cids))
	for _, cid := range cids {
		if cid != "" {
			cidSet[cid] = struct{}{}
		}
	}
	if len(cidSet) == 0 {
		return nil
	}

	var cancels []context.CancelCauseFunc
	var abortHooks []func()
	var dones []<-chan struct{}

	m.mu.Lock()
	for cid := range cidSet {
		m.stoppingConvs[cid]++
	}
	for id, t := range m.tasks {
		if _, match := cidSet[t.conversationID]; !match {
			continue
		}
		delete(m.tasks, id)
		t.aborted = true
		cancels = append(cancels, t.cancel)
		abortHooks = append(abortHooks, t.abortHooks...)
		t.abortHooks = nil
		dones = append(dones, t.doneCh)
		m.draining = append(m.draining, t.doneCh)
	}
	m.mu.Unlock()

	defer func() {
		m.mu.Lock()
		for cid := range cidSet {
			if m.stoppingConvs[cid] <= 1 {
				delete(m.stoppingConvs, cid)
			} else {
				m.stoppingConvs[cid]--
			}
		}
		m.mu.Unlock()
	}()

	cancelErr := errors.NewService("cancelled", 499, "Conversation stopped.", nil)
	for _, c := range cancels {
		c(cancelErr)
	}
	for _, hook := range abortHooks {
		safeInvokeHook(hook)
	}
	if len(dones) > 0 {
		m.notify.Broadcast()
	}

	err := m.waitDones(ctx, dones)
	m.compactDraining()
	return err
}

// DrainAll permanently closes the manager, aborts all remaining tasks and abort hooks,
// and waits for every running and previously-draining task goroutine to exit, bounded by ctx.
// Called by Session.Close.
func (m *BackgroundTaskManager) DrainAll(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	var cancels []context.CancelCauseFunc
	var abortHooks []func()

	m.mu.Lock()
	m.closed = true
	for id, t := range m.tasks {
		delete(m.tasks, id)
		t.aborted = true
		cancels = append(cancels, t.cancel)
		abortHooks = append(abortHooks, t.abortHooks...)
		t.abortHooks = nil
		m.draining = append(m.draining, t.doneCh)
	}
	m.mu.Unlock()

	cancelErr := errors.NewService("cancelled", 499, "Session closed.", nil)
	for _, c := range cancels {
		c(cancelErr)
	}
	for _, hook := range abortHooks {
		safeInvokeHook(hook)
	}
	m.notify.Broadcast()

	done := make(chan struct{})
	go func() {
		m.wg.Wait()
		close(done)
	}()

	select {
	case <-done:
		m.mu.Lock()
		clear(m.draining)
		m.draining = nil
		m.mu.Unlock()
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// DrainingCount returns the number of still-exiting tasks currently tracked in the draining queue.
func (m *BackgroundTaskManager) DrainingCount() int {
	m.compactDraining()
	m.mu.Lock()
	n := len(m.draining)
	m.mu.Unlock()
	return n
}

func (m *BackgroundTaskManager) waitDones(ctx context.Context, dones []<-chan struct{}) error {
	for _, ch := range dones {
		select {
		case <-ch:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return nil
}

func (m *BackgroundTaskManager) compactDraining() {
	m.mu.Lock()
	defer m.mu.Unlock()
	kept := m.draining[:0]
	for _, ch := range m.draining {
		select {
		case <-ch:
			// finished
		default:
			kept = append(kept, ch)
		}
	}
	clear(m.draining[len(kept):])
	m.draining = kept
}

// ExecuteTool dispatches raw JSON arguments from a `background_task` built-in tool call.
func (m *BackgroundTaskManager) ExecuteTool(ctx context.Context, cid string, rawArgs map[string]any) (map[string]any, error) {
	if rawArgs == nil {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "action"})
	}
	action, ok := rawArgs["action"].(string)
	if !ok || action == "" {
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "action"})
	}
	return m.HandleBuiltinAction(ctx, cid, action, rawArgs)
}

// HandleBuiltinAction executes one `background_task` action (`list`, `status`, `wait`,
// `stop`/`cancel`, `detach`) for conversation cid with strict argument validation and exact
// Solaris error codes (`400 invalid-arguments`, `404 background-task-not-found`,
// `403 background-detach-not-allowed`, `499 cancelled`).
func (m *BackgroundTaskManager) HandleBuiltinAction(ctx context.Context, cid, action string, args map[string]any) (map[string]any, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if args == nil {
		args = map[string]any{}
	}

	switch action {
	case "list":
		if err := util.OnlyKeys(args, []string{"action"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		m.mu.Lock()
		type listItem struct {
			createdAt string
			taskID    string
			view      map[string]any
		}
		var items []listItem
		for _, t := range m.tasks {
			if t.published && t.conversationID == cid {
				items = append(items, listItem{
					createdAt: t.createdAt,
					taskID:    t.taskID,
					view:      t.viewLocked(),
				})
			}
		}
		m.mu.Unlock()
		slices.SortFunc(items, func(a, b listItem) int {
			if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
				return c
			}
			return cmp.Compare(a.taskID, b.taskID)
		})
		views := make([]map[string]any, len(items))
		for i, it := range items {
			views[i] = it.view
		}
		return map[string]any{"tasks": views}, nil

	case "status":
		if err := util.OnlyKeys(args, []string{"action", "taskId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		tid, err := requireNonEmptyTaskID(args)
		if err != nil {
			return nil, err
		}
		m.mu.Lock()
		t, ok := m.tasks[tid]
		if !ok || !t.published || t.conversationID != cid {
			m.mu.Unlock()
			return nil, errors.NewService("background-task-not-found", 404, "", map[string]any{"taskId": tid})
		}
		view := t.viewLocked()
		m.mu.Unlock()
		return view, nil

	case "detach":
		if err := util.OnlyKeys(args, []string{"action", "taskId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		tid, err := requireNonEmptyTaskID(args)
		if err != nil {
			return nil, err
		}
		m.mu.Lock()
		t, ok := m.tasks[tid]
		if !ok || !t.published || t.conversationID != cid {
			m.mu.Unlock()
			return nil, errors.NewService("background-task-not-found", 404, "", map[string]any{"taskId": tid})
		}
		if !t.allowDetach {
			m.mu.Unlock()
			return nil, errors.NewService("background-detach-not-allowed", 403, "", map[string]any{"taskId": tid})
		}
		if t.done || t.status != BackgroundStatusRunning {
			status := string(t.status)
			m.mu.Unlock()
			return nil, errors.NewService("invalid-state", 409, "cannot detach an already-terminal background task", map[string]any{
				"taskId": tid,
				"status": status,
			})
		}
		t.detached = true
		view := t.viewLocked()
		m.mu.Unlock()
		m.notify.Broadcast()
		return view, nil

	case "stop", "cancel":
		if err := util.OnlyKeys(args, []string{"action", "taskId"}, "invalid-arguments"); err != nil {
			return nil, err
		}
		tid, err := requireNonEmptyTaskID(args)
		if err != nil {
			return nil, err
		}
		var cancelFn context.CancelCauseFunc
		var abortHooks []func()
		var doneCh <-chan struct{}

		m.mu.Lock()
		t, ok := m.tasks[tid]
		if !ok || !t.published || t.conversationID != cid {
			m.mu.Unlock()
			return nil, errors.NewService("background-task-not-found", 404, "", map[string]any{"taskId": tid})
		}
		t.aborted = true
		cancelFn = t.cancel
		abortHooks = slices.Clone(t.abortHooks)
		t.abortHooks = nil
		doneCh = t.doneCh
		m.mu.Unlock()

		cancelErr := errors.NewService("cancelled", 499, "Background task stopped.", nil)
		if cancelFn != nil {
			cancelFn(cancelErr)
		}
		for _, hook := range abortHooks {
			safeInvokeHook(hook)
		}

		if doneCh != nil {
			select {
			case <-doneCh:
			case <-ctx.Done():
				return nil, errors.NewService("cancelled", 499, "", nil).WithCause(ctx.Err())
			}
		}

		m.mu.Lock()
		t, ok = m.tasks[tid]
		if !ok {
			m.mu.Unlock()
			return nil, errors.NewService("background-task-not-found", 404, "", map[string]any{"taskId": tid})
		}
		if !t.done {
			t.status = BackgroundStatusCancelled
			t.errorCode = "cancelled"
			t.done = true
		}
		view := t.viewLocked()
		m.mu.Unlock()
		m.notify.Broadcast()
		return view, nil

	case "wait":
		return m.handleWaitAction(ctx, cid, args)

	default:
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "action"})
	}
}

func (m *BackgroundTaskManager) handleWaitAction(ctx context.Context, cid string, args map[string]any) (map[string]any, error) {
	if err := util.OnlyKeys(args, []string{"action", "taskId", "taskIds", "mode", "until", "timeoutMs"}, "invalid-arguments"); err != nil {
		return nil, err
	}

	timeoutMS := DefaultBackgroundWaitTimeoutMS
	if rawTimeout, exists := args["timeoutMs"]; exists {
		v, ok := util.ParseSafeNonNegInt(rawTimeout)
		if !ok || v < 1 {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "timeoutMs"})
		}
		timeoutMS = v
	}

	mode := "any"
	if rawMode, exists := args["mode"]; exists {
		ms, ok := rawMode.(string)
		if !ok || (ms != "any" && ms != "all") {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "mode"})
		}
		mode = ms
	}

	until := "terminal"
	if rawUntil, exists := args["until"]; exists {
		us, ok := rawUntil.(string)
		if !ok || (us != "terminal" && us != "progress") {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "until"})
		}
		until = us
	}

	_, hasTaskID := args["taskId"]
	_, hasTaskIDs := args["taskIds"]
	if hasTaskID && hasTaskIDs {
		return nil, errors.NewService("invalid-arguments", 400, "cannot specify both taskId and taskIds", nil)
	}

	var targetIDs []string
	var progressBaseline map[string]uint64
	switch {
	case hasTaskIDs:
		parsed, err := parseTaskIDSlice(args["taskIds"])
		if err != nil {
			return nil, err
		}
		targetIDs = parsed
	case hasTaskID:
		tid, err := requireNonEmptyTaskID(args)
		if err != nil {
			return nil, err
		}
		targetIDs = []string{tid}
	default:
		m.mu.Lock()
		type pair struct {
			createdAt   string
			taskID      string
			progressSeq uint64
		}
		var owned []pair
		for _, t := range m.tasks {
			if t.published && t.conversationID == cid {
				owned = append(owned, pair{createdAt: t.createdAt, taskID: t.taskID, progressSeq: t.progressSeq})
			}
		}
		m.mu.Unlock()
		slices.SortFunc(owned, func(a, b pair) int {
			if c := cmp.Compare(a.createdAt, b.createdAt); c != 0 {
				return c
			}
			return cmp.Compare(a.taskID, b.taskID)
		})
		targetIDs = make([]string, len(owned))
		if until == "progress" {
			progressBaseline = make(map[string]uint64, len(owned))
		}
		for i, o := range owned {
			targetIDs[i] = o.taskID
			if progressBaseline != nil {
				progressBaseline[o.taskID] = o.progressSeq
			}
		}
	}

	if len(targetIDs) == 0 {
		return map[string]any{
			"status": "empty",
			"tasks":  []map[string]any{},
		}, nil
	}

	if until == "progress" && progressBaseline == nil {
		progressBaseline = make(map[string]uint64, len(targetIDs))
		m.mu.Lock()
		for _, tid := range targetIDs {
			t, ok := m.tasks[tid]
			if !ok || !t.published || t.conversationID != cid {
				m.mu.Unlock()
				return nil, errors.NewService("background-task-not-found", 404, "", map[string]any{"taskId": tid})
			}
			progressBaseline[tid] = t.progressSeq
		}
		m.mu.Unlock()
	}

	clock := m.effectiveClock()
	waitTimer := clock.After(clampMSDuration(timeoutMS))

	for {
		notifyCh := m.notify.WaitChan()

		if ctx.Err() != nil {
			return nil, errors.NewService("cancelled", 499, "", nil).WithCause(ctx.Err())
		}

		settled, views, lookupErr := m.evaluateWaitTargets(cid, targetIDs, mode, until, progressBaseline)
		if lookupErr != nil {
			return nil, lookupErr
		}
		if settled {
			return map[string]any{
				"status": "settled",
				"tasks":  views,
			}, nil
		}

		select {
		case <-ctx.Done():
			return nil, errors.NewService("cancelled", 499, "", nil).WithCause(ctx.Err())
		case <-notifyCh:
		case <-waitTimer:
			doneNow, finalViews, err := m.evaluateWaitTargets(cid, targetIDs, mode, until, progressBaseline)
			if err != nil {
				return nil, err
			}
			status := "timed_out"
			if doneNow {
				status = "settled"
			}
			return map[string]any{
				"status": status,
				"tasks":  finalViews,
			}, nil
		}
	}
}

func (m *BackgroundTaskManager) evaluateWaitTargets(
	cid string,
	targetIDs []string,
	mode, until string,
	progressBaseline map[string]uint64,
) (bool, []map[string]any, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	views := make([]map[string]any, 0, len(targetIDs))
	matchedCount := 0
	for _, tid := range targetIDs {
		t, ok := m.tasks[tid]
		if !ok || !t.published || t.conversationID != cid {
			return false, nil, errors.NewService("background-task-not-found", 404, "", map[string]any{"taskId": tid})
		}
		qualifies := t.status != BackgroundStatusRunning || (until == "progress" && t.progressSeq > progressBaseline[tid])
		if qualifies {
			matchedCount++
		}
		views = append(views, t.viewLocked())
	}

	settled := false
	if mode == "all" {
		settled = matchedCount == len(targetIDs)
	} else {
		settled = matchedCount > 0
	}
	return settled, views, nil
}

func requireNonEmptyTaskID(args map[string]any) (string, error) {
	raw, exists := args["taskId"]
	if !exists {
		return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "taskId"})
	}
	s, ok := raw.(string)
	if !ok || strings.TrimSpace(s) == "" {
		return "", errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "taskId"})
	}
	return s, nil
}

func parseTaskIDSlice(raw any) ([]string, error) {
	var out []string
	switch list := raw.(type) {
	case []string:
		out = make([]string, len(list))
		copy(out, list)
	case []any:
		out = make([]string, len(list))
		for i, elem := range list {
			s, ok := elem.(string)
			if !ok {
				return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "taskIds"})
			}
			out[i] = s
		}
	default:
		return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "taskIds"})
	}

	seen := make(map[string]struct{}, len(out))
	for _, tid := range out {
		if strings.TrimSpace(tid) == "" {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "taskIds"})
		}
		if _, dup := seen[tid]; dup {
			return nil, errors.NewService("invalid-arguments", 400, "", map[string]any{"field": "taskIds", "duplicateId": tid})
		}
		seen[tid] = struct{}{}
	}
	return out, nil
}
