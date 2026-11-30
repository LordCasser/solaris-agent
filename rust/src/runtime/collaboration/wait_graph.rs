//! Synchronous cycle-detecting DependencyWaitGraph for `conversation_observe(wait=true)` & `conversation_ask` (Layer 3).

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
    edges: HashMap<String, HashMap<String, usize>>,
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
        let mut g = self.graph.inner.lock().unwrap();
        if let Some(row) = g.edges.get_mut(&self.waiter) {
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
                g.edges.remove(&self.waiter);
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

    fn reaches(edges: &HashMap<String, HashMap<String, usize>>, start: &str, goal: &str) -> bool {
        let mut visited: HashSet<&str> = HashSet::new();
        let mut stack: Vec<&str> = vec![start];
        while let Some(node) = stack.pop() {
            if node == goal {
                return true;
            }
            if !visited.insert(node) {
                continue;
            }
            if let Some(neighbors) = edges.get(node) {
                for nxt in neighbors.keys() {
                    stack.push(nxt.as_str());
                }
            }
        }
        false
    }

    /// Synchronously validate acyclicity and acquire edges `waiter -> targets`.
    /// Rejects self-wait and mutual/transitive cycles with `409 deadlock-detected`.
    pub(crate) fn acquire(&self, waiter: &str, targets: &[String]) -> Result<WaitLease> {
        let unique: Vec<String> = {
            let mut seen = HashSet::new();
            targets
                .iter()
                .filter(|t| !t.is_empty() && seen.insert(t.as_str()))
                .cloned()
                .collect()
        };
        if unique.is_empty() {
            return Ok(WaitLease {
                graph: self.clone(),
                waiter: waiter.to_owned(),
                targets: Vec::new(),
                released: true,
            });
        }
        let mut g = self.inner.lock().unwrap();
        for t in &unique {
            if t == waiter || Self::reaches(&g.edges, t, waiter) {
                return Err(Error::new("deadlock-detected", 409)
                    .with_details(json!({"waiter": waiter, "target": t})));
            }
        }
        let row = g.edges.entry(waiter.to_owned()).or_default();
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

    pub(crate) fn try_acquire_wait_edge(
        &self,
        waiter: &str,
        targets: &[String],
    ) -> Result<WaitLease> {
        self.acquire(waiter, targets)
    }
}
