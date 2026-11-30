//! Controlled SidebandCommit handle: collects synthetic backfills, CompactionView, and meta, seals after on_complete.

use std::collections::BTreeMap;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use serde_json::Value;

use crate::errors::{Error, Result};

struct CommitInner {
    synthetic_exchanges: Vec<Value>,
    compaction_view: Option<Value>,
    meta_updates: BTreeMap<String, Value>,
}

/// Bounded mutation collector handed to sideband `on_complete` callbacks.
/// Callbacks run OUTSIDE the session commit lock; mutations are flushed
/// atomically inside the commit lock ONLY after `on_complete` returns and `seal()` runs.
pub struct SidebandCommit {
    target_closed: bool,
    sealed: AtomicBool,
    inner: Mutex<CommitInner>,
}

impl SidebandCommit {
    pub(crate) fn new(target_closed: bool) -> Self {
        Self {
            target_closed,
            sealed: AtomicBool::new(false),
            inner: Mutex::new(CommitInner {
                synthetic_exchanges: Vec::new(),
                compaction_view: None,
                meta_updates: BTreeMap::new(),
            }),
        }
    }

    pub(crate) fn seal(&self) {
        self.sealed.store(true, Ordering::SeqCst);
    }

    pub fn record_synthetic_exchange(&self, exchange: Value) -> Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(Error::new("sideband-sealed", 409));
        }
        if self.target_closed {
            // Read-only sideband on closed conversations performs zero writeback!
            return Ok(());
        }
        self.inner
            .lock()
            .unwrap()
            .synthetic_exchanges
            .push(exchange);
        Ok(())
    }

    pub fn commit_compaction_view(&self, view: Value) -> Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(Error::new("sideband-sealed", 409));
        }
        if self.target_closed {
            return Ok(());
        }
        self.inner.lock().unwrap().compaction_view = Some(view);
        Ok(())
    }

    pub fn set_conversation_meta(&self, key: impl Into<String>, value: Value) -> Result<()> {
        if self.sealed.load(Ordering::SeqCst) {
            return Err(Error::new("sideband-sealed", 409));
        }
        let key = key.into();
        if key.is_empty() {
            return Err(Error::new("invalid-metadata", 400));
        }
        if self.target_closed {
            return Ok(());
        }
        self.inner.lock().unwrap().meta_updates.insert(key, value);
        Ok(())
    }

    pub(crate) fn take_mutations(&self) -> (Vec<Value>, Option<Value>, BTreeMap<String, Value>) {
        let mut g = self.inner.lock().unwrap();
        let ex = std::mem::take(&mut g.synthetic_exchanges);
        let cv = g.compaction_view.take();
        let meta = std::mem::take(&mut g.meta_updates);
        (ex, cv, meta)
    }
}
