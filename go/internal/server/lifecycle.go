package server

import (
	"context"
	stderrors "errors"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/definitions"
	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/session"
	"github.com/LordCasser/solaris-agent/go/v2/internal/storage"
	"github.com/LordCasser/solaris-agent/go/v2/internal/util"
)

// SurfaceReadWriteGate is a writer-preferring, context-cancellable reader-writer gate
// coordinating concurrent session lifecycle operations (`CreateSession`, `OpenSession`,
// `ForkSession` as readers) against atomic `UpdateSurface` (writer).
type SurfaceReadWriteGate struct {
	mu             sync.Mutex
	activeReaders  int
	writerActive   bool
	waitingWriters int
	waitCh         chan struct{}
}

// NewSurfaceReadWriteGate constructs an initialized SurfaceReadWriteGate.
func NewSurfaceReadWriteGate() *SurfaceReadWriteGate {
	return &SurfaceReadWriteGate{
		waitCh: make(chan struct{}),
	}
}

func (g *SurfaceReadWriteGate) broadcastLocked() {
	close(g.waitCh)
	g.waitCh = make(chan struct{})
}

func (g *SurfaceReadWriteGate) makeReadReleaser() func() {
	return sync.OnceFunc(func() {
		g.mu.Lock()
		g.activeReaders--
		if g.activeReaders == 0 {
			g.broadcastLocked()
		}
		g.mu.Unlock()
	})
}

// TryAcquireRead attempts a non-blocking read acquisition when no writer is active or waiting.
func (g *SurfaceReadWriteGate) TryAcquireRead() (func(), bool) {
	g.mu.Lock()
	if g.writerActive || g.waitingWriters > 0 {
		g.mu.Unlock()
		return nil, false
	}
	g.activeReaders++
	g.mu.Unlock()
	return g.makeReadReleaser(), true
}

// AcquireRead acquires a read slot, waiting until no writer is active or queued.
// Honors ctx cancellation cleanly without leaking goroutines or slots.
func (g *SurfaceReadWriteGate) AcquireRead(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	for {
		if err := ctx.Err(); err != nil {
			return nil, cancelledError(err)
		}
		g.mu.Lock()
		if !g.writerActive && g.waitingWriters == 0 {
			g.activeReaders++
			g.mu.Unlock()
			return g.makeReadReleaser(), nil
		}
		ch := g.waitCh
		g.mu.Unlock()

		select {
		case <-ch:
		case <-ctx.Done():
			return nil, cancelledError(ctx.Err())
		}
	}
}

// AcquireWrite acquires the exclusive write slot, draining all active readers and blocking
// subsequent readers until released. Honors ctx cancellation cleanly and wakes readers if
// cancelled before acquiring.
func (g *SurfaceReadWriteGate) AcquireWrite(ctx context.Context) (func(), error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return nil, cancelledError(err)
	}

	g.mu.Lock()
	g.waitingWriters++
	for {
		if !g.writerActive && g.activeReaders == 0 {
			g.waitingWriters--
			g.writerActive = true
			g.mu.Unlock()
			return sync.OnceFunc(func() {
				g.mu.Lock()
				g.writerActive = false
				g.broadcastLocked()
				g.mu.Unlock()
			}), nil
		}
		if err := ctx.Err(); err != nil {
			g.waitingWriters--
			g.broadcastLocked()
			g.mu.Unlock()
			return nil, cancelledError(err)
		}
		ch := g.waitCh
		g.mu.Unlock()

		select {
		case <-ch:
			g.mu.Lock()
		case <-ctx.Done():
			g.mu.Lock()
			g.waitingWriters--
			g.broadcastLocked()
			g.mu.Unlock()
			return nil, cancelledError(ctx.Err())
		}
	}
}

// openingSessionEntry coordinates concurrent double-open convergence and cancel-safe atomic
// teardown for a single sessionID currently being opened from disk.
type openingSessionEntry struct {
	cancelFlag  atomic.Bool
	waiters     int
	aborted     bool
	published   bool
	session     *session.Session
	err         error
	done        chan struct{}
	cleanupDone chan struct{}
}

// serverLifecycle holds all in-memory session lifecycle coordination state protected strictly
// by AgentServer.lifecycleMu (never held across blocking disk I/O).
type serverLifecycle struct {
	closed             bool
	activeOps          int
	openingSessions    int
	surfaceUpdating    bool
	closing            map[string]struct{}
	exclusiveOps       map[string]struct{}
	opening            map[string]*openingSessionEntry
	forkReaders        map[string]int
	openByIdentity     map[storage.FileIdentity]string
	identityBySession  map[string]storage.FileIdentity
	deletingByIdentity map[storage.FileIdentity]struct{}
	openSessions       map[string]*session.Session
	sessionLocks       map[string]*storage.VolumeLock
}

func newServerLifecycle() serverLifecycle {
	return serverLifecycle{
		closing:            make(map[string]struct{}),
		exclusiveOps:       make(map[string]struct{}),
		opening:            make(map[string]*openingSessionEntry),
		forkReaders:        make(map[string]int),
		openByIdentity:     make(map[storage.FileIdentity]string),
		identityBySession:  make(map[string]storage.FileIdentity),
		deletingByIdentity: make(map[storage.FileIdentity]struct{}),
		openSessions:       make(map[string]*session.Session),
		sessionLocks:       make(map[string]*storage.VolumeLock),
	}
}

func cancelledError(cause error) error {
	err := errors.NewService("cancelled", 499, "", nil)
	if cause != nil {
		err.WithCause(cause)
	}
	return err
}

func (s *AgentServer) ensureOpen() error {
	s.lifecycleMu.Lock()
	closed := s.lc.closed
	s.lifecycleMu.Unlock()
	if closed {
		return errors.NewService("server-closed", 503, "", nil)
	}
	return nil
}

func (s *AgentServer) transitioningError(sessionID string) error {
	if s.layout.LockScope == storage.LockScopeSession {
		return errors.NewService("session-already-open", 409, "", map[string]any{
			"constraint": "storage-owner",
			"sessionId":  sessionID,
		})
	}
	return errors.NewService("session-busy", 409, "", map[string]any{
		"sessionId": sessionID,
	})
}

func (s *AgentServer) makeSessionHooks(sessionID string) (registered *atomic.Bool, onClosing, onClosed func()) {
	reg := &atomic.Bool{}
	onClosing = func() {
		if !reg.Load() {
			return
		}
		s.lifecycleMu.Lock()
		s.lc.closing[sessionID] = struct{}{}
		delete(s.lc.openSessions, sessionID)
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
	}
	onClosed = func() {
		if !reg.Load() {
			return
		}
		s.lifecycleMu.Lock()
		delete(s.lc.openSessions, sessionID)
		lk := s.lc.sessionLocks[sessionID]
		delete(s.lc.sessionLocks, sessionID)
		s.lifecycleMu.Unlock()

		if lk != nil {
			_ = lk.Release()
		}

		s.lifecycleMu.Lock()
		delete(s.lc.closing, sessionID)
		if ident, ok := s.lc.identityBySession[sessionID]; ok {
			delete(s.lc.identityBySession, sessionID)
			if owner, exists := s.lc.openByIdentity[ident]; exists && owner == sessionID {
				delete(s.lc.openByIdentity, ident)
			}
		}
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
	}
	return reg, onClosing, onClosed
}

// registerOpenedSessionLocked registers sess into openSessions, sessionLocks, and
// openByIdentity while the caller holds s.lifecycleMu. On error, acquiredLock is NOT stored
// and remains the caller's responsibility to release.
func (s *AgentServer) registerOpenedSessionLocked(
	sessionID string,
	sess *session.Session,
	registered *atomic.Bool,
	acquiredLock *storage.VolumeLock,
	ident storage.FileIdentity,
	hasIdent bool,
) error {
	if s.lc.closed {
		return errors.NewService("server-closed", 503, "", nil)
	}
	if _, closing := s.lc.closing[sessionID]; closing {
		return s.transitioningError(sessionID)
	}
	if hasIdent {
		if owner, ok := s.lc.openByIdentity[ident]; ok && owner != sessionID {
			return errors.NewService("session-already-open", 409, "", map[string]any{
				"constraint": "storage-owner",
				"sessionId":  sessionID,
			})
		}
		if _, deleting := s.lc.deletingByIdentity[ident]; deleting {
			return errors.NewService("session-busy", 409, "", map[string]any{
				"sessionId": sessionID,
			})
		}
	}
	if _, exists := s.lc.openSessions[sessionID]; exists {
		return errors.NewService("session-already-exists", 409, "", map[string]any{
			"sessionId": sessionID,
		})
	}
	if acquiredLock != nil {
		s.lc.sessionLocks[sessionID] = acquiredLock
	}
	if hasIdent {
		s.lc.openByIdentity[ident] = sessionID
		s.lc.identityBySession[sessionID] = ident
	}
	s.lc.openSessions[sessionID] = sess
	registered.Store(true)
	return nil
}

func isRegularFile(path string) bool {
	info, err := os.Stat(path)
	return err == nil && info.Mode().IsRegular()
}

func pathExists(path string) bool {
	_, err := os.Stat(path)
	return err == nil
}

// acquireExistingSessionLock acquires a session-scoped lock strictly without creating missing
// directories (`createDir = false`) and re-verifies journal existence under lock so a
// concurrently deleted session is never resurrected as an empty directory or orphan lock file.
func acquireExistingSessionLock(paths storage.SessionPaths) (*storage.VolumeLock, error) {
	if !isRegularFile(paths.JournalPath) {
		return nil, errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": paths.SessionID,
		})
	}
	lk, err := storage.AcquireLock(paths.LockDir, paths.LockFile, storage.LockScopeSession, paths.SessionID, false)
	if err != nil {
		return nil, err
	}
	if !isRegularFile(paths.JournalPath) {
		releaseAndRemoveOrphanLock(paths.LockDir, paths.LockPath, lk)
		return nil, errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": paths.SessionID,
		})
	}
	return lk, nil
}

func releaseAndRemoveOrphanLock(lockDir, lockPath string, lk *storage.VolumeLock) {
	if lk == nil {
		return
	}
	staging := filepath.Join(lockDir, ".delete-lock-"+util.NewUUID())
	staged := os.Rename(lockPath, staging) == nil
	_ = lk.Release()
	if staged {
		_ = os.Remove(staging)
	}
}

// acquireNewSessionLock acquires a session-scoped lock for a newly created or forked session,
// mapping lock contention on an existing journal to `409 session-already-exists`.
func acquireNewSessionLock(paths storage.SessionPaths) (*storage.VolumeLock, bool, error) {
	dirCreated := paths.SessionDir != "" && !pathExists(paths.SessionDir)
	lk, err := storage.AcquireLock(paths.LockDir, paths.LockFile, storage.LockScopeSession, paths.SessionID, true)
	if err != nil {
		if errors.IsCode(err, "session-already-open") && isRegularFile(paths.JournalPath) {
			return nil, false, errors.NewService("session-already-exists", 409, "", map[string]any{
				"sessionId": paths.SessionID,
			})
		}
		return nil, false, err
	}
	if isRegularFile(paths.JournalPath) {
		_ = lk.Release()
		return nil, false, errors.NewService("session-already-exists", 409, "", map[string]any{
			"sessionId": paths.SessionID,
		})
	}
	return lk, dirCreated, nil
}

// DeleteSession deletes a quiescent session's durable journal, artifacts, index files, and
// any legacy `skills.json` / `<sid>.skills.json` files. Waits cleanly for any active
// `ForkSession` source readers (`forkReaders[sessionID] == 0`) and never holds `lifecycleMu`
// or `SessionCore.mu` across blocking disk I/O.
func (s *AgentServer) DeleteSession(ctx context.Context, sessionID string) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return cancelledError(err)
	}
	paths, err := s.layout.SessionPathsFor(sessionID)
	if err != nil {
		return err
	}

	var (
		opened    *session.Session
		takenLock *storage.VolumeLock
		delIdent  storage.FileIdentity
		hasDelID  bool
	)

	// Acquire per-session exclusivity & wait for forkReaders == 0 with ZERO disk I/O under lock.
	for {
		if err := ctx.Err(); err != nil {
			return cancelledError(err)
		}
		waitCh := s.lifecycleBroadcaster.WaitChan()
		s.lifecycleMu.Lock()
		if s.lc.closed {
			s.lifecycleMu.Unlock()
			return errors.NewService("server-closed", 503, "", nil)
		}
		if _, closing := s.lc.closing[sessionID]; closing {
			s.lifecycleMu.Unlock()
			return s.transitioningError(sessionID)
		}
		_, hasExclusive := s.lc.exclusiveOps[sessionID]
		_, hasOpening := s.lc.opening[sessionID]
		if hasExclusive || hasOpening || s.lc.forkReaders[sessionID] > 0 {
			s.lifecycleMu.Unlock()
			select {
			case <-waitCh:
				continue
			case <-ctx.Done():
				return cancelledError(ctx.Err())
			}
		}

		existing := s.lc.openSessions[sessionID]
		if existing != nil {
			// Strict acyclic lock order: lifecycleMu -> SessionCore.mu (zero disk I/O!).
			reserveErr := existing.Core().WithState(ctx, func(st *host.SessionState) error {
				if existing.IsBusyLocked(st) || st.HasAnyClosingConversations() || !st.Journal.IsPointReady() {
					return errors.NewService("session-busy", 409, "", map[string]any{
						"sessionId": sessionID,
					})
				}
				if !existing.ReserveForDeletion() {
					return s.transitioningError(sessionID)
				}
				// Seal immediately under SessionCore.mu with ZERO disk I/O so no new mutations
				// or UpdateSurface passes can touch st while opened.Close() drains outside locks.
				st.ResourcesClosing = true
				return nil
			})
			if reserveErr != nil {
				s.lifecycleMu.Unlock()
				if errors.IsCode(reserveErr, "session-closed") {
					return s.transitioningError(sessionID)
				}
				return reserveErr
			}

			opened = existing
			delete(s.lc.openSessions, sessionID)
			takenLock = s.lc.sessionLocks[sessionID]
			delete(s.lc.sessionLocks, sessionID)
			if ident, ok := s.lc.identityBySession[sessionID]; ok {
				s.lc.deletingByIdentity[ident] = struct{}{}
				delIdent = ident
				hasDelID = true
			}
		}

		s.lc.activeOps++
		s.lc.exclusiveOps[sessionID] = struct{}{}
		s.lifecycleMu.Unlock()
		break
	}

	defer func() {
		s.lifecycleMu.Lock()
		if hasDelID {
			delete(s.lc.deletingByIdentity, delIdent)
		}
		delete(s.lc.exclusiveOps, sessionID)
		s.lc.activeOps--
		s.lifecycleMu.Unlock()
		s.lifecycleBroadcaster.Broadcast()
	}()

	// Open session deletion path.
	if opened != nil {
		opened.Core().NotifyStateChange()
		_ = opened.Close(context.Background())

		if s.layout.LockScope == storage.LockScopeSession && takenLock == nil {
			return errors.NewService("storage-failed", 503, "", nil)
		}
		if !pathExists(paths.JournalPath) {
			if takenLock != nil {
				_ = takenLock.Release()
			}
			return errors.NewService("session-not-found", 404, "", map[string]any{
				"sessionId": sessionID,
			})
		}
		if err := storage.LockedCleanupSessionPaths(s.layout.SessionsRoot, paths, takenLock, true); err != nil {
			return err
		}
		cleanupLegacyFlatSessionDir(s.layout.SessionsRoot, paths)
		return nil
	}

	// Cold (unopened) session deletion path.
	if !isRegularFile(paths.JournalPath) {
		return errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": sessionID,
		})
	}

	// Guard against APFS / case-insensitive FS aliases targeting an open or deleting session.
	if ident, idErr := storage.ComputeFileIdentity(paths.JournalPath); idErr == nil {
		s.lifecycleMu.Lock()
		if owner, ok := s.lc.openByIdentity[ident]; ok && owner != sessionID {
			s.lifecycleMu.Unlock()
			return errors.NewService("session-already-open", 409, "", map[string]any{
				"constraint": "storage-owner",
				"sessionId":  sessionID,
			})
		}
		if _, deleting := s.lc.deletingByIdentity[ident]; deleting {
			s.lifecycleMu.Unlock()
			return errors.NewService("session-busy", 409, "", map[string]any{
				"sessionId": sessionID,
			})
		}
		s.lc.deletingByIdentity[ident] = struct{}{}
		delIdent = ident
		hasDelID = true
		s.lifecycleMu.Unlock()
	}

	var heldLock *storage.VolumeLock
	defer func() {
		if heldLock != nil {
			_ = heldLock.Release()
		}
	}()
	if s.layout.LockScope == storage.LockScopeSession {
		lk, err := acquireExistingSessionLock(paths)
		if err != nil {
			return err
		}
		heldLock = lk
	}

	if err := storage.VerifyReadOnlyMetaFromPath(paths.JournalPath, sessionID); err != nil {
		return err
	}
	j, err := storage.OpenPinnedReadOnly(paths.JournalPath, storage.JournalOpenOptions{
		SessionID:    sessionID,
		ArtifactsDir: paths.ArtifactsDir,
		IndexDir:     paths.IndexDir,
		ReadOnly:     true,
	})
	if err != nil {
		if stderrors.Is(err, os.ErrNotExist) {
			return errors.NewService("session-not-found", 404, "", map[string]any{
				"sessionId": sessionID,
			})
		}
		return err
	}
	ws := j.WorkingSet()
	meta, ok := ws[records.SessionMetaKey].(map[string]any)
	if !ok || meta == nil {
		_ = j.CloseWithoutPublish()
		return errors.NewService("corrupt-session", 503, "", nil)
	}
	if sid, _ := meta["sessionId"].(string); sid != sessionID {
		_ = j.CloseWithoutPublish()
		return errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": sessionID,
		})
	}
	if err := records.ValidateSessionSchemaVersion(meta); err != nil {
		_ = j.CloseWithoutPublish()
		return err
	}
	ready := j.IsPointReady()
	_ = j.CloseWithoutPublish()
	if !ready {
		return errors.NewService("session-busy", 409, "", map[string]any{
			"sessionId": sessionID,
		})
	}
	if s.layout.LockScope == storage.LockScopeSession && heldLock == nil {
		return errors.NewService("storage-failed", 503, "", nil)
	}
	if !pathExists(paths.JournalPath) {
		return errors.NewService("session-not-found", 404, "", map[string]any{
			"sessionId": sessionID,
		})
	}

	lkToClean := heldLock
	heldLock = nil
	if err := storage.LockedCleanupSessionPaths(s.layout.SessionsRoot, paths, lkToClean, true); err != nil {
		return err
	}
	cleanupLegacyFlatSessionDir(s.layout.SessionsRoot, paths)
	return nil
}

func cleanupLegacyFlatSessionDir(sessionsRoot string, paths storage.SessionPaths) {
	if paths.Layout != storage.LayoutFlat {
		return
	}
	// Best-effort removal of an empty legacy `<sid>/` directory ONLY.
	// MUST NEVER unlink regular files (e.g. session `"foo"`'s journal `foo.jsonl`
	// when deleting flat session `"foo.jsonl"`).
	_ = storage.RemoveEmptyDirOnly(filepath.Join(sessionsRoot, paths.SessionID))
}

// Close performs singleflight, idempotent, orderly server shutdown:
//  1. Mark server closed and wake waiting operations with `503 server-closed`;
//  2. Unbind, stop watching, and drain any bound `SkillLoader` first;
//  3. Close all open sessions (draining all goroutines before releasing session locks)
//     and wait until every in-flight update/open/fork/delete/read completes;
//  4. Release any remaining session locks, close managed MCP connections, and release the
//     volume lock.
func (s *AgentServer) Close(ctx context.Context) error {
	if ctx == nil {
		ctx = context.Background()
	}

	s.closeMu.Lock()
	if !s.closeStarted {
		s.closeStarted = true
		done := make(chan struct{})
		s.closeDone = done
		go func() {
			err := s.executeClose()
			s.closeMu.Lock()
			s.closeErr = err
			close(done)
			s.closeMu.Unlock()
		}()
	}
	done := s.closeDone
	s.closeMu.Unlock()

	select {
	case <-done:
		s.closeMu.Lock()
		err := s.closeErr
		s.closeMu.Unlock()
		return err
	default:
	}

	select {
	case <-done:
		s.closeMu.Lock()
		err := s.closeErr
		s.closeMu.Unlock()
		return err
	case <-ctx.Done():
		return cancelledError(ctx.Err())
	}
}

func (s *AgentServer) executeClose() error {
	s.lifecycleMu.Lock()
	s.lc.closed = true
	for _, entry := range s.lc.opening {
		if entry != nil {
			entry.aborted = true
			entry.cancelFlag.Store(true)
		}
	}
	s.lifecycleMu.Unlock()
	s.lifecycleBroadcaster.Broadcast()

	var firstErr error
	drainCtx := context.Background()

	// 1. Unbind, stop watcher, and drain in-flight SkillLoader reload first.
	if s.skillLoader != nil {
		if err := s.skillLoader.StopAndDrainForServerClose(drainCtx); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// 2. Close all open sessions and wait until all in-flight ops & drains reach zero.
	for {
		s.lifecycleMu.Lock()
		openList := make([]*session.Session, 0, len(s.lc.openSessions))
		for _, sess := range s.lc.openSessions {
			if sess != nil {
				openList = append(openList, sess)
			}
		}
		s.lifecycleMu.Unlock()

		for _, sess := range openList {
			if err := sess.Close(drainCtx); err != nil && firstErr == nil {
				firstErr = err
			}
		}

		waitCh := s.lifecycleBroadcaster.WaitChan()
		s.lifecycleMu.Lock()
		drained := s.lc.activeOps == 0 &&
			!s.lc.surfaceUpdating &&
			s.lc.openingSessions == 0 &&
			len(s.lc.closing) == 0 &&
			len(s.lc.exclusiveOps) == 0 &&
			len(s.lc.opening) == 0 &&
			len(s.lc.forkReaders) == 0 &&
			len(s.lc.deletingByIdentity) == 0 &&
			len(s.lc.openSessions) == 0
		s.lifecycleMu.Unlock()
		if drained {
			break
		}
		<-waitCh
	}

	// 3. Release any remaining session locks defensively.
	s.lifecycleMu.Lock()
	remainingLocks := make([]*storage.VolumeLock, 0, len(s.lc.sessionLocks))
	for _, lk := range s.lc.sessionLocks {
		if lk != nil {
			remainingLocks = append(remainingLocks, lk)
		}
	}
	clear(s.lc.sessionLocks)
	clear(s.lc.openByIdentity)
	clear(s.lc.identityBySession)
	s.lifecycleMu.Unlock()
	for _, lk := range remainingLocks {
		if err := lk.Release(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// 4. Close managed MCP connections.
	s.mcpMu.Lock()
	conns := s.mcpConnections
	s.mcpConnections = nil
	s.mcpMu.Unlock()
	for _, conn := range conns {
		if conn == nil {
			continue
		}
		if err := closeMCPConnection(drainCtx, conn); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	// 5. Release volume lock strictly last.
	s.volumeLockMu.Lock()
	volLock := s.volumeLock
	s.volumeLock = nil
	s.volumeLockMu.Unlock()
	if volLock != nil {
		if err := volLock.Release(); err != nil && firstErr == nil {
			firstErr = err
		}
	}

	return firstErr
}

func closeMCPConnection(ctx context.Context, conn *definitions.MCPConnection) (err error) {
	defer func() {
		if r := recover(); r != nil {
			if err == nil {
				err = errors.NewService("storage-failed", 503, "mcp close panic", nil)
			}
		}
	}()
	return conn.Close(ctx)
}
