//! Unified synchronous cycle-detecting `DependencyWaitGraph` covering BOTH:
//! - Explicit synchronous waits (`conversation_observe(wait=true)` and `conversation_ask`)
//! - Active formal delegation mirror edges (`delegation:*` in `queued | running`)
//!
//! Strict lock ordering across the entire codebase: ALWAYS `SessionState` (`commitMutex`) -> `DependencyWaitGraph`.
//! NEVER acquire `SessionState` while holding `DependencyWaitGraph`'s internal mutex!

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};

use serde_json::json;

use crate::errors::{Error, Result};

#[derive(Clone, Default)]
pub(crate) struct DependencyWaitGraph {
    inner: Arc<Mutex<GraphInner>>,
}

#[derive(Default)]
struct GraphInner {
    /// Explicit synchronous wait edges (`observe(wait=true)` & `conversation_ask`): `waiter -> target -> refcount`.
    explicit: HashMap<String, HashMap<String, usize>>,
    /// Active formal delegation records mirrored by `delegationRef -> (delegatorCid, targetCid)`.
    active_delegations: HashMap<String, (String, String)>,
    /// Derived adjacency refcounts for `active_delegations`: `delegator -> target -> count`.
    delegation_adj: HashMap<String, HashMap<String, usize>>,
}

pub(crate) struct WaitLease {
    graph: DependencyWaitGraph,
    waiter: String,
    targets: Vec<String>,
    released: bool,
}

impl WaitLease {
    pub(crate) fn release(&mut self) {
        if self.released {
            return;
        }
        self.released = true;
        let mut g = self.graph.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(row) = g.explicit.get_mut(&self.waiter) {
            for t in &self.targets {
                if let Some(cnt) = row.get_mut(t) {
                    if *cnt <= 1 {
                        row.remove(t);
                    } else {
                        *cnt -= 1;
                    }
                }
            }
            if row.is_empty() {
                g.explicit.remove(&self.waiter);
            }
        }
    }
}

impl Drop for WaitLease {
    fn drop(&mut self) {
        self.release();
    }
}

impl DependencyWaitGraph {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn reaches_explicit(g: &GraphInner, start: &str, goal: &str) -> bool {
        let mut visited: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = vec![start];
        while let Some(node) = stack.pop() {
            if node == goal {
                return true;
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(neighbors) = g.explicit.get(node) {
                for nxt in neighbors.keys() {
                    stack.push(nxt.as_str());
                }
            }
        }
        false
    }

    fn reaches_union(g: &GraphInner, start: &str, goal: &str) -> bool {
        let mut visited: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = vec![start];
        while let Some(node) = stack.pop() {
            if node == goal {
                return true;
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(neighbors) = g.explicit.get(node) {
                for nxt in neighbors.keys() {
                    stack.push(nxt.as_str());
                }
            }
            if let Some(neighbors) = g.delegation_adj.get(node) {
                for nxt in neighbors.keys() {
                    stack.push(nxt.as_str());
                }
            }
        }
        false
    }

    fn unique_targets(targets: &[String]) -> Vec<String> {
        let mut seen = HashSet::new();
        targets
            .iter()
            .filter(|t| !t.is_empty() && seen.insert(t.as_str()))
            .cloned()
            .collect()
    }

    /// Acquire explicit wait edges for `conversation_observe(wait=true)`, validating acyclicity
    /// over `explicit ∪ activeDelegation`.
    pub(crate) fn acquire_observe(&self, waiter: &str, targets: &[String]) -> Result<WaitLease> {
        let unique = Self::unique_targets(targets);
        if unique.is_empty() {
            return Ok(WaitLease {
                graph: self.clone(),
                waiter: waiter.to_owned(),
                targets: Vec::new(),
                released: true,
            });
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for t in &unique {
            if t == waiter || Self::reaches_union(&g, t, waiter) {
                return Err(Error::new("deadlock-detected", 409)
                    .with_details(json!({"waiter": waiter, "target": t})));
            }
        }
        let row = g.explicit.entry(waiter.to_owned()).or_default();
        for t in &unique {
            *row.entry(t.clone()).or_insert(0) += 1;
        }
        Ok(WaitLease {
            graph: self.clone(),
            waiter: waiter.to_owned(),
            targets: unique,
            released: false,
        })
    }

    /// Acquire explicit wait edges for read-only `conversation_ask`, validating acyclicity
    /// ONLY over `explicit` (read-only sideband never blocks on active turns, so a delegated
    /// child may safely ask its delegating parent while the parent awaits delegation settlement).
    pub(crate) fn acquire_ask(&self, waiter: &str, targets: &[String]) -> Result<WaitLease> {
        let unique = Self::unique_targets(targets);
        if unique.is_empty() {
            return Ok(WaitLease {
                graph: self.clone(),
                waiter: waiter.to_owned(),
                targets: Vec::new(),
                released: true,
            });
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for t in &unique {
            if t == waiter || Self::reaches_explicit(&g, t, waiter) {
                return Err(Error::new("deadlock-detected", 409)
                    .with_details(json!({"waiter": waiter, "target": t})));
            }
        }
        let row = g.explicit.entry(waiter.to_owned()).or_default();
        for t in &unique {
            *row.entry(t.clone()).or_insert(0) += 1;
        }
        Ok(WaitLease {
            graph: self.clone(),
            waiter: waiter.to_owned(),
            targets: unique,
            released: false,
        })
    }

    /// Atomically check acyclicity over `explicit ∪ activeDelegation` and pre-insert a formal
    /// delegation mirror edge `delegator -> target` keyed by `call_ref`.
    /// MUST be called under `SessionState` (`commitMutex`) lock (preserving `commitMutex -> waitGraph`),
    /// and rolled back via `remove_delegation_edge` if the subsequent journal commit fails.
    pub(crate) fn try_insert_delegation_edge(
        &self,
        call_ref: &str,
        delegator: &str,
        target: &str,
    ) -> Result<()> {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if delegator == target || Self::reaches_union(&g, target, delegator) {
            return Err(Error::new("deadlock-detected", 409)
                .with_details(json!({"waiter": delegator, "target": target})));
        }
        Self::insert_delegation_locked(&mut g, call_ref, delegator, target);
        Ok(())
    }

    fn insert_delegation_locked(g: &mut GraphInner, call_ref: &str, delegator: &str, target: &str) {
        if let Some((old_from, old_to)) = g
            .active_delegations
            .insert(call_ref.to_owned(), (delegator.to_owned(), target.to_owned()))
        {
            Self::decrement_delegation_adj(g, &old_from, &old_to);
        }
        *g.delegation_adj
            .entry(delegator.to_owned())
            .or_default()
            .entry(target.to_owned())
            .or_insert(0) += 1;
    }

    fn decrement_delegation_adj(g: &mut GraphInner, from: &str, to: &str) {
        if let Some(row) = g.delegation_adj.get_mut(from) {
            if let Some(cnt) = row.get_mut(to) {
                if *cnt <= 1 {
                    row.remove(to);
                } else {
                    *cnt -= 1;
                }
            }
            if row.is_empty() {
                g.delegation_adj.remove(from);
            }
        }
    }

    pub(crate) fn remove_delegation_edge(&self, call_ref: &str) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        if let Some((from, to)) = g.active_delegations.remove(call_ref) {
            Self::decrement_delegation_adj(&mut g, &from, &to);
        }
    }

    pub(crate) fn remove_delegation_edges(&self, call_refs: &[String]) {
        if call_refs.is_empty() {
            return;
        }
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        for cr in call_refs {
            if let Some((from, to)) = g.active_delegations.remove(cr) {
                Self::decrement_delegation_adj(&mut g, &from, &to);
            }
        }
    }

    /// Atomically replace the active delegation mirror edge set from authoritative `working_set`
    /// records (used on session `open`/`recover`, `rewind`, and `close`).
    pub(crate) fn sync_delegation_edges(&self, edges: Vec<(String, String, String)>) {
        let mut g = self.inner.lock().unwrap_or_else(|e| e.into_inner());
        g.active_delegations.clear();
        g.delegation_adj.clear();
        for (call_ref, from, to) in edges {
            Self::insert_delegation_locked(&mut g, &call_ref, &from, &to);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unified_wait_graph_distinguishes_observe_delegate_vs_ask() {
        let g = DependencyWaitGraph::new();
        // P delegates to C -> active delegation edge P -> C
        g.try_insert_delegation_edge("d1", "P", "C").unwrap();

        // C cannot delegate back to P (cycle on explicit ∪ activeDelegation)
        let err = g.try_insert_delegation_edge("d2", "C", "P").unwrap_err();
        assert_eq!(err.code, "deadlock-detected");
        assert_eq!(err.status, 409);

        // C cannot observe(wait=true) P while P->C delegation is active
        let obs_err = g.acquire_observe("C", &["P".into()]).err().unwrap();
        assert_eq!(obs_err.code, "deadlock-detected");

        // C CAN ask P (read-only sideband checks explicit edges only!)
        let ask_lease = g.acquire_ask("C", &["P".into()]).unwrap();
        // While C is asking P, P cannot ask C (explicit cycle)
        assert_eq!(
            g.acquire_ask("P", &["C".into()]).err().unwrap().code,
            "deadlock-detected"
        );
        drop(ask_lease);

        // Removing d1 immediately allows C to observe P!
        g.remove_delegation_edge("d1");
        let obs_ok = g.acquire_observe("C", &["P".into()]).unwrap();
        drop(obs_ok);
    }
}
