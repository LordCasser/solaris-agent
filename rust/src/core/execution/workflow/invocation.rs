//! One advance's local qualification and close notification, never a checkpoint owner.

use super::context::invalid;
use crate::core::execution::qualification::{Permit, Qualification};
use crate::errors::{Error, Result};
use crate::session::{Session, SessionState, deadline_of};
use crate::util::{epoch_ms, now};
use futures_util::future::BoxFuture;
use std::collections::HashSet;
use std::sync::{Arc, Mutex, MutexGuard};
use tokio::sync::watch;

#[derive(Default)]
pub(super) struct Gate {
    pub closed: bool,
    pub active_keys: HashSet<String>,
    // 直接请求的在途 key,与 active_keys 并列且互不读取:S7 决定在途请求
    // 不阻塞 save/finish,也不参与 advance 返回时的在途裁决。
    pub active_requests: HashSet<String>,
}

pub(crate) struct Invocation {
    pub(super) gate: Mutex<Gate>,
    session: Arc<Session>,
    request_id: String,
    branch: Option<String>,
    deadline: Option<String>,
    close: watch::Sender<bool>,
}
impl Invocation {
    pub(super) fn new(session: &Arc<Session>, record: &serde_json::Value) -> Arc<Self> {
        Arc::new(Self {
            gate: Mutex::new(Gate::default()),
            session: Arc::clone(session),
            request_id: record["requestId"].as_str().unwrap_or_default().into(),
            branch: record["branchId"].as_str().map(str::to_owned),
            deadline: deadline_of(record),
            close: watch::channel(false).0,
        })
    }
    pub(super) fn close(&self) -> bool {
        let mut gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        gate.closed = true;
        let active = !gate.active_keys.is_empty();
        self.close.send_replace(true);
        active
    }
    pub(super) fn register(self: &Arc<Self>, key: &str) -> Result<InvestigationGuard> {
        // Session liveness and key admission share phase commit's gate→state order.
        let mut gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if gate.closed {
            return Err(invalid());
        }
        self.check_live(&self.session.lock())?;
        if !gate.active_keys.insert(key.into()) {
            return Err(invalid());
        }
        let active = InvestigationGuard {
            invocation: Arc::clone(self),
            key: key.into(),
        };
        drop(gate);
        crate::core::execution::qualification::check(&self.session, Some(self.as_ref()))?;
        Ok(active)
    }
    /// 直接请求的同 key 在途登记,镜像 [`Self::register`] 但落在独立的
    /// `active_requests` 集合:与调查集合互不读取,重复同 key 在配置解析、
    /// 缓存查找与第二次外部派发之前拒绝(与 `register` 一样,入口的
    /// `check` 已读一次时钟)。
    pub(super) fn register_request(self: &Arc<Self>, key: &str) -> Result<RequestGuard> {
        // Session liveness and key admission share phase commit's gate→state order.
        let mut gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if gate.closed {
            return Err(invalid());
        }
        self.check_live(&self.session.lock())?;
        if !gate.active_requests.insert(key.into()) {
            return Err(invalid());
        }
        let active = RequestGuard {
            invocation: Arc::clone(self),
            key: key.into(),
        };
        drop(gate);
        crate::core::execution::qualification::check(&self.session, Some(self.as_ref()))?;
        Ok(active)
    }
    fn check_live(&self, state: &SessionState) -> Result<()> {
        if self.session.closing() || state.settled_for(&self.request_id) {
            return Err(invalid());
        }
        let input = state.input(&self.request_id).ok_or_else(invalid)?;
        if input["status"] != "accepted" {
            return Err(invalid());
        }
        if let Some(branch) = &self.branch {
            let current = state
                .journal
                .records()
                .get(crate::records::timeline::CURRENT_KEY)
                .and_then(|value| value["branchId"].as_str())
                .ok_or_else(invalid)?;
            if current != branch || input["branchId"] != current {
                return Err(invalid());
            }
        }
        // 活动轮仍可推进,即使调度还记着这轮的 blocked:那是检查点,不是另一轮。
        // 定时器由 holds_no_wait 压住,轮的真实终态才清掉 blocked。调度级受阻
        // 没有 active,这里同样拒绝。
        if self.session.channel().is_loop()
            && !state.schedule.as_ref().is_some_and(|schedule| {
                schedule["active"] == self.request_id && schedule.get("stoppedAt").is_none()
            })
        {
            return Err(invalid());
        }
        Ok(())
    }
    pub(super) fn check_state(&self, state: &SessionState, at: &str) -> Result<()> {
        self.check_live(state)?;
        if self.deadline.as_deref().is_some_and(|deadline| {
            epoch_ms(deadline).is_none_or(|deadline| epoch_ms(at).is_none_or(|at| at >= deadline))
        }) {
            return Err(Error::deadline());
        }
        Ok(())
    }
}
struct InvocationPermit<'a> {
    invocation: &'a Invocation,
    _gate: MutexGuard<'a, Gate>,
    at: String,
}
impl Permit for InvocationPermit<'_> {
    fn check(&self, state: &SessionState) -> Result<()> {
        self.invocation.check_state(state, &self.at)
    }
}
impl Qualification for Invocation {
    fn enter(&self) -> Result<Box<dyn Permit + '_>> {
        if self.gate.lock().unwrap_or_else(|p| p.into_inner()).closed {
            return Err(invalid());
        }
        let at = now();
        let gate = self.gate.lock().unwrap_or_else(|p| p.into_inner());
        if gate.closed {
            return Err(invalid());
        }
        Ok(Box::new(InvocationPermit {
            invocation: self,
            _gate: gate,
            at,
        }))
    }
    fn cancelled(&self) -> BoxFuture<'_, ()> {
        Box::pin(async move {
            let mut close = self.close.subscribe();
            while !*close.borrow_and_update() {
                if close.changed().await.is_err() {
                    break;
                }
            }
        })
    }
}
pub(super) struct InvestigationGuard {
    invocation: Arc<Invocation>,
    key: String,
}
impl Drop for InvestigationGuard {
    fn drop(&mut self) {
        self.invocation
            .gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .active_keys
            .remove(&self.key);
    }
}
pub(super) struct RequestGuard {
    invocation: Arc<Invocation>,
    key: String,
}
impl Drop for RequestGuard {
    fn drop(&mut self) {
        self.invocation
            .gate
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .active_requests
            .remove(&self.key);
    }
}
pub(super) struct ClosingAdvance {
    pub future: BoxFuture<'static, Result<()>>,
    pub invocation: Arc<Invocation>,
}
impl std::future::Future for ClosingAdvance {
    type Output = Result<()>;
    fn poll(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Self::Output> {
        self.future.as_mut().poll(cx)
    }
}
impl Drop for ClosingAdvance {
    fn drop(&mut self) {
        self.invocation.close();
    }
}

/// Installed before invoking host advance, including synchronous panic and future drop.
pub(super) struct CloseGuard(pub Arc<Invocation>);
impl Drop for CloseGuard {
    fn drop(&mut self) {
        self.0.close();
    }
}
