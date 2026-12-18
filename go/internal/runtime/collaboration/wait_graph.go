// Package collaboration implements Solaris Go SDK's L4.4 cross-conversation collaboration plane:
//   - Unified cycle-detecting DependencyWaitGraph (`explicit ∪ activeDelegation`) and RAII WaitLease;
//   - Durable per-conversation Inbox (`conv:<cid>:inbox:*`), host PostToInbox coalescing & idempotency,
//     multi-hop artifact provenance transfer, and single-event `conversation_inbox_delivery` draining;
//   - Formal delegation lifecycle (`1 delegation = 1 dedicated Turn`), all 5 settlement points
//     (turn terminal, POSIX WUNTRACED pause, OTP DOWN subtree close, cancel reclaim, 4-class recovery),
//     QNX late-reply isolation, and POSIX SIGTTIN transitive HITL clock-freeze detection;
//   - All 8 built-in `conversation_*` collaboration tool argument parsers and core executors
//     (`spawn`, `configure`, `delegate`, `observe`, `ask`, `send`, `cancel`, `terminate`).
//
// Layer 4, subRank 4: imports ONLY stdlib, L0 (errors, util), L1 (definitions, records),
// L2 (storage), L3 (surface), L4.0 (scheduler, taskboard, tools), L4.1 (host),
// L4.2 (rtcontext, interaction), and L4.3 (sideband). Never imports execution or L5.
//
// Global lock ordering invariant (strictly acyclic):
//
//	SessionCore.mu -> DependencyWaitGraph.mu
//
// NEVER acquire SessionCore.mu while holding DependencyWaitGraph.mu.
package collaboration

import (
	"cmp"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"github.com/LordCasser/solaris-agent/go/v2/internal/errors"
	"github.com/LordCasser/solaris-agent/go/v2/internal/records"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/host"
	"github.com/LordCasser/solaris-agent/go/v2/internal/runtime/scheduler"
)

// DelegationMirrorEdge mirrors one active unsettled (`queued` | `running`) formal delegation
// `(delegatorId -> targetId, callRef)` owned by an active delegator turn.
type DelegationMirrorEdge struct {
	CallRef     string
	DelegatorID string
	TargetID    string
}

// DependencyWaitGraph maintains the session-wide directed wait graph inside one mutex:
//   - Explicit synchronous waits (`conversation_observe(wait=true)` and `conversation_ask`);
//   - Active formal delegation mirror edges (`delegation:*` in `queued` | `running` owned by active turns);
//   - `inDelegationGateWait` membership for POSIX `SIGTTIN` transitive HITL clock-freeze detection.
//
// Conversation tree `parentId -> activeChild` is NEVER treated as an implicit wait edge.
//
// Lock ordering: ALWAYS acquire `SessionCore.mu` BEFORE `DependencyWaitGraph.mu`.
// Notifications (`broadcaster.Broadcast()` / `onNotify`) are ALWAYS dispatched outside `mu`.
type DependencyWaitGraph struct {
	mu                   sync.Mutex
	explicit             map[string]map[string]int
	activeDelegations    map[string]DelegationMirrorEdge
	delegationAdj        map[string]map[string]int
	inDelegationGateWait map[string]struct{}
	onNotify             func()

	broadcaster *scheduler.Broadcaster
}

// NewDependencyWaitGraph creates an empty DependencyWaitGraph.
func NewDependencyWaitGraph() *DependencyWaitGraph {
	return &DependencyWaitGraph{
		explicit:             make(map[string]map[string]int),
		activeDelegations:    make(map[string]DelegationMirrorEdge),
		delegationAdj:        make(map[string]map[string]int),
		inDelegationGateWait: make(map[string]struct{}),
		broadcaster:          scheduler.NewBroadcaster(),
	}
}

// SetNotifyHook registers an optional external state-change callback (such as `core.NotifyStateChange`)
// invoked strictly outside `DependencyWaitGraph.mu` whenever Notify or gate-wait transitions occur.
func (g *DependencyWaitGraph) SetNotifyHook(fn func()) {
	if g == nil {
		return
	}
	g.mu.Lock()
	g.onNotify = fn
	g.mu.Unlock()
}

// WaitChan returns the current close-and-replace broadcast channel closed on the next Notify().
// Callers MUST capture WaitChan() BEFORE inspecting state to avoid missed wakeups.
func (g *DependencyWaitGraph) WaitChan() <-chan struct{} {
	if g == nil {
		ch := make(chan struct{})
		close(ch)
		return ch
	}
	return g.broadcaster.WaitChan()
}

// Notify broadcasts to all local waiters and invokes the optional external notify hook outside `mu`.
func (g *DependencyWaitGraph) Notify() {
	if g == nil {
		return
	}
	g.broadcaster.Broadcast()
	g.mu.Lock()
	hook := g.onNotify
	g.mu.Unlock()
	if hook != nil {
		hook()
	}
}

// EnterDelegationGateWait marks cid as suspended in CompletionGate Step ② waiting on open
// delegations, broadcasting stateChange outside `mu` when membership changes.
func (g *DependencyWaitGraph) EnterDelegationGateWait(cid string) bool {
	if g == nil || cid == "" {
		return false
	}
	g.mu.Lock()
	_, existed := g.inDelegationGateWait[cid]
	if !existed {
		g.inDelegationGateWait[cid] = struct{}{}
	}
	g.mu.Unlock()
	if !existed {
		g.Notify()
		return true
	}
	return false
}

// LeaveDelegationGateWait clears cid's CompletionGate Step ② wait marker, broadcasting stateChange
// outside `mu` when membership changes.
func (g *DependencyWaitGraph) LeaveDelegationGateWait(cid string) bool {
	if g == nil || cid == "" {
		return false
	}
	g.mu.Lock()
	_, existed := g.inDelegationGateWait[cid]
	if existed {
		delete(g.inDelegationGateWait, cid)
	}
	g.mu.Unlock()
	if existed {
		g.Notify()
		return true
	}
	return false
}

// IsInDelegationGateWait reports whether cid is currently suspended in CompletionGate Step ②.
func (g *DependencyWaitGraph) IsInDelegationGateWait(cid string) bool {
	if g == nil || cid == "" {
		return false
	}
	g.mu.Lock()
	_, ok := g.inDelegationGateWait[cid]
	g.mu.Unlock()
	return ok
}

// WaitLease represents an acquired explicit wait edge set on DependencyWaitGraph.
// Release is concurrency-safe and idempotent.
type WaitLease struct {
	graph    *DependencyWaitGraph
	waiter   string
	targets  []string
	released atomic.Bool
}

// Release idempotently releases all explicit wait edges held by this WaitLease.
func (l *WaitLease) Release() {
	if l == nil || l.graph == nil {
		return
	}
	if l.released.Swap(true) {
		return
	}
	if len(l.targets) == 0 {
		return
	}
	g := l.graph
	g.mu.Lock()
	if row, ok := g.explicit[l.waiter]; ok {
		for _, t := range l.targets {
			if cnt := row[t]; cnt <= 1 {
				delete(row, t)
			} else {
				row[t] = cnt - 1
			}
		}
		if len(row) == 0 {
			delete(g.explicit, l.waiter)
		}
	}
	g.mu.Unlock()
}

// WouldCycle reports whether adding directed edges `from -> targets` would create a cycle.
// When includeDelegations is true, checks `explicit ∪ activeDelegation`; when false, checks `explicit` only.
func (g *DependencyWaitGraph) WouldCycle(from string, targets []string, includeDelegations bool) bool {
	if g == nil || from == "" || len(targets) == 0 {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, t := range targets {
		if t == "" {
			continue
		}
		if t == from || g.canReachLocked(t, from, includeDelegations) {
			return true
		}
	}
	return false
}

// AcquireObserve atomically checks acyclicity over `explicit ∪ activeDelegation` and registers
// explicit wait edges `caller -> targets` for `conversation_observe(wait=true)`.
// Rejects any cycle (self, binary, or multi-hop transitive) with `409 deadlock-detected`.
func (g *DependencyWaitGraph) AcquireObserve(caller string, targets []string) (*WaitLease, error) {
	return g.acquireExplicit(caller, targets, true)
}

// AcquireAsk atomically checks acyclicity ONLY over `explicit` wait edges and registers
// `caller -> target` for read-only `conversation_ask`, permitting a delegated child to
// consult its delegator without false deadlock while still blocking explicit ask/observe cycles.
func (g *DependencyWaitGraph) AcquireAsk(caller, target string) (*WaitLease, error) {
	if target == "" {
		return &WaitLease{graph: g, waiter: caller}, nil
	}
	return g.acquireExplicit(caller, []string{target}, false)
}

// AcquireAskTargets atomically checks acyclicity ONLY over `explicit` wait edges for multiple targets.
func (g *DependencyWaitGraph) AcquireAskTargets(caller string, targets []string) (*WaitLease, error) {
	return g.acquireExplicit(caller, targets, false)
}

func (g *DependencyWaitGraph) acquireExplicit(caller string, targets []string, includeDelegations bool) (*WaitLease, error) {
	unique := uniqueNonEmptyStrings(targets)
	if len(unique) == 0 {
		lease := &WaitLease{graph: g, waiter: caller}
		lease.released.Store(true)
		return lease, nil
	}
	if g == nil {
		return &WaitLease{waiter: caller, targets: unique}, nil
	}

	g.mu.Lock()
	defer g.mu.Unlock()

	for _, t := range unique {
		if t == caller || g.canReachLocked(t, caller, includeDelegations) {
			return nil, errors.NewService("deadlock-detected", 409, "", map[string]any{
				"waiterId": caller,
				"waiter":   caller,
				"target":   t,
				"targets":  slices.Clone(unique),
			})
		}
	}

	row := g.explicit[caller]
	if row == nil {
		row = make(map[string]int, len(unique))
		g.explicit[caller] = row
	}
	for _, t := range unique {
		row[t]++
	}
	return &WaitLease{
		graph:   g,
		waiter:  caller,
		targets: unique,
	}, nil
}

// TryInsertDelegationEdge atomically checks acyclicity over `explicit ∪ activeDelegation` and
// pre-inserts formal delegation mirror edge `(delegator -> target, ref)`.
//
// MUST be called while holding `SessionCore.mu` (preserving `SessionCore.mu -> DependencyWaitGraph.mu`).
// Caller MUST call `RemoveDelegationEdge(ref)` if the subsequent journal append fails.
func (g *DependencyWaitGraph) TryInsertDelegationEdge(delegator, target, ref string) error {
	if g == nil {
		return nil
	}
	g.mu.Lock()
	defer g.mu.Unlock()

	if delegator == target || g.canReachLocked(target, delegator, true) {
		return errors.NewService("deadlock-detected", 409, "", map[string]any{
			"waiterId": delegator,
			"waiter":   delegator,
			"target":   target,
			"targets":  []string{target},
			"callRef":  ref,
		})
	}
	g.insertDelegationLocked(DelegationMirrorEdge{
		CallRef:     ref,
		DelegatorID: delegator,
		TargetID:    target,
	})
	return nil
}

// RemoveDelegationEdge removes one settled, cancelled, or rolled-back delegation mirror edge by ref.
func (g *DependencyWaitGraph) RemoveDelegationEdge(ref string) {
	if g == nil || ref == "" {
		return
	}
	g.mu.Lock()
	if edge, ok := g.activeDelegations[ref]; ok {
		delete(g.activeDelegations, ref)
		g.decrementDelegationAdjLocked(edge.DelegatorID, edge.TargetID)
	}
	g.mu.Unlock()
}

// RemoveDelegationEdges removes multiple delegation mirror edges atomically.
func (g *DependencyWaitGraph) RemoveDelegationEdges(refs []string) {
	if g == nil || len(refs) == 0 {
		return
	}
	g.mu.Lock()
	for _, ref := range refs {
		if edge, ok := g.activeDelegations[ref]; ok {
			delete(g.activeDelegations, ref)
			g.decrementDelegationAdjLocked(edge.DelegatorID, edge.TargetID)
		}
	}
	g.mu.Unlock()
}

// SyncDelegationEdges atomically replaces the active delegation mirror edge set (used on open,
// recover, rewind, and session close).
func (g *DependencyWaitGraph) SyncDelegationEdges(edges []DelegationMirrorEdge) {
	if g == nil {
		return
	}
	g.mu.Lock()
	clear(g.activeDelegations)
	clear(g.delegationAdj)
	for _, edge := range edges {
		if edge.CallRef == "" || edge.DelegatorID == "" || edge.TargetID == "" {
			continue
		}
		g.insertDelegationLocked(edge)
	}
	g.mu.Unlock()
}

// SyncDelegationEdgesFromState recomputes active delegation mirror edges from st's authoritative
// workingSet and atomically replaces the graph's activeDelegations table.
// MUST be called with `SessionCore.mu` held (preserving `SessionCore.mu -> DependencyWaitGraph.mu`).
func (g *DependencyWaitGraph) SyncDelegationEdgesFromState(st *host.SessionState) {
	if g == nil {
		return
	}
	if st == nil || st.Journal == nil {
		g.SyncDelegationEdges(nil)
		return
	}
	edges := CollectActiveDelegationMirrorEdges(st.Journal.WorkingSet())
	g.SyncDelegationEdges(edges)
}

// CollectActiveDelegationMirrorEdges extracts all open (`queued` | `running`) delegation mirror edges
// whose delegator conversation is currently `active` on the matching `delegatorTurnId`.
func CollectActiveDelegationMirrorEdges(workingSet map[string]any) []DelegationMirrorEdge {
	if len(workingSet) == 0 {
		return nil
	}
	var edges []DelegationMirrorEdge
	for key, raw := range workingSet {
		if !strings.HasPrefix(key, records.DelegationPrefix) {
			continue
		}
		obj, ok := raw.(map[string]any)
		if !ok || obj == nil {
			continue
		}
		status, _ := obj["status"].(string)
		if !records.IsDelegationUnsettled(records.DelegationStatus(status)) {
			continue
		}
		dref, _ := obj["delegationRef"].(string)
		dref = cmp.Or(dref, strings.TrimPrefix(key, records.DelegationPrefix))
		delegatorCID, _ := obj["delegatorConversationId"].(string)
		delegatorTID, _ := obj["delegatorTurnId"].(string)
		targetCID, _ := obj["targetConversationId"].(string)
		if dref == "" || delegatorCID == "" || delegatorTID == "" || targetCID == "" {
			continue
		}
		delegatorConv, ok := workingSet[records.ConversationKey(delegatorCID)].(map[string]any)
		if !ok || delegatorConv == nil {
			continue
		}
		lc, _ := delegatorConv["lifecycle"].(string)
		activeTID, _ := delegatorConv["activeTurnId"].(string)
		if lc == string(records.LifecycleActive) && activeTID == delegatorTID {
			edges = append(edges, DelegationMirrorEdge{
				CallRef:     dref,
				DelegatorID: delegatorCID,
				TargetID:    targetCID,
			})
		}
	}
	slices.SortFunc(edges, func(a, b DelegationMirrorEdge) int {
		return cmp.Compare(a.CallRef, b.CallRef)
	})
	return edges
}

// HasExplicitEdge reports whether an explicit wait edge `waiter -> target` is currently active.
func (g *DependencyWaitGraph) HasExplicitEdge(waiter, target string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.explicit[waiter][target] > 0
}

// HasDelegationEdge reports whether a delegation mirror edge with callRef is currently tracked.
func (g *DependencyWaitGraph) HasDelegationEdge(callRef string) bool {
	if g == nil {
		return false
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	_, ok := g.activeDelegations[callRef]
	return ok
}

// ActiveDelegationCount returns the current number of active delegation mirror edges.
func (g *DependencyWaitGraph) ActiveDelegationCount() int {
	if g == nil {
		return 0
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	return len(g.activeDelegations)
}

func (g *DependencyWaitGraph) insertDelegationLocked(edge DelegationMirrorEdge) {
	if prev, existed := g.activeDelegations[edge.CallRef]; existed {
		g.decrementDelegationAdjLocked(prev.DelegatorID, prev.TargetID)
	}
	g.activeDelegations[edge.CallRef] = edge
	row := g.delegationAdj[edge.DelegatorID]
	if row == nil {
		row = make(map[string]int)
		g.delegationAdj[edge.DelegatorID] = row
	}
	row[edge.TargetID]++
}

func (g *DependencyWaitGraph) decrementDelegationAdjLocked(from, to string) {
	row, ok := g.delegationAdj[from]
	if !ok {
		return
	}
	if cnt := row[to]; cnt <= 1 {
		delete(row, to)
	} else {
		row[to] = cnt - 1
	}
	if len(row) == 0 {
		delete(g.delegationAdj, from)
	}
}

func (g *DependencyWaitGraph) canReachLocked(start, goal string, includeDelegations bool) bool {
	visited := make(map[string]struct{})
	stack := []string{start}
	for len(stack) > 0 {
		n := len(stack) - 1
		cur := stack[n]
		stack = stack[:n]
		if cur == goal {
			return true
		}
		if _, seen := visited[cur]; seen {
			continue
		}
		visited[cur] = struct{}{}
		if row, ok := g.explicit[cur]; ok {
			for nxt := range row {
				if _, seen := visited[nxt]; !seen {
					stack = append(stack, nxt)
				}
			}
		}
		if includeDelegations {
			if row, ok := g.delegationAdj[cur]; ok {
				for nxt := range row {
					if _, seen := visited[nxt]; !seen {
						stack = append(stack, nxt)
					}
				}
			}
		}
	}
	return false
}

func uniqueNonEmptyStrings(items []string) []string {
	if len(items) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(items))
	out := make([]string, 0, len(items))
	for _, s := range items {
		if s == "" {
			continue
		}
		if _, dup := seen[s]; dup {
			continue
		}
		seen[s] = struct{}{}
		out = append(out, s)
	}
	return out
}
