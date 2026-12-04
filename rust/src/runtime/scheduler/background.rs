//! Bounded BackgroundTaskManager and on-demand `background_task` built-in tool (Layer 2).

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::Notify;

use crate::definitions::BoxFuture;
use crate::errors::{Error, Result};
use crate::util::time::{deadline_after, now};

pub(crate) const DEFAULT_MAX_BACKGROUND_TASKS: usize = 8;

struct TaskState {
    task_id: String,
    conversation_id: String,
    turn_id: String,
    tool_name: String,
    allow_detach: bool,
    expires_at: String,
    created_at: String,
    status: String,
    published: bool,
    detached: bool,
    progress: Option<String>,
    result_value: Option<Value>,
    error_code: Option<String>,
    error_message: Option<String>,
    ready_value: Option<Value>,
    done: bool,
    cancel_tx: tokio::sync::watch::Sender<bool>,
    handle: Option<tokio::task::JoinHandle<()>>,
}

impl TaskState {
    fn view(&self) -> Value {
        let mut item = json!({
            "taskId": self.task_id,
            "toolName": self.tool_name,
            "status": self.status,
            "detached": self.detached,
            "createdAt": self.created_at,
            "expiresAt": self.expires_at,
        });
        if let Some(ref p) = self.progress {
            item["progress"] = json!(p);
        }
        if self.status == "succeeded"
            && let Some(ref v) = self.result_value
        {
            item["result"] = v.clone();
        } else if let Some(ref c) = self.error_code {
            item["error"] = json!({"code": c, "message": self.error_message});
        }
        item
    }
}

pub(crate) enum ForegroundOutcome {
    Finished(Value),
    Ready(Value),
    Handoff,
    Failed { code: String, message: String },
}

pub(crate) struct StartedBackground {
    pub foreground: BoxFuture<ForegroundOutcome>,
    pub publish: Box<dyn FnOnce() + Send>,
}

pub(crate) struct BackgroundTaskManager {
    max_tasks: usize,
    tasks: Arc<Mutex<HashMap<String, TaskState>>>,
    notify: Arc<Notify>,
    draining: Arc<Mutex<Vec<tokio::task::JoinHandle<()>>>>,
}

impl BackgroundTaskManager {
    pub(crate) fn new(max_tasks: usize) -> Self {
        Self {
            max_tasks: max_tasks.max(1),
            tasks: Arc::new(Mutex::new(HashMap::new())),
            notify: Arc::new(Notify::new()),
            draining: Arc::new(Mutex::new(Vec::new())),
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn start(
        &self,
        task_id: String,
        conversation_id: String,
        turn_id: String,
        tool_name: String,
        allow_detach: bool,
        foreground_timeout_ms: u64,
        max_lifetime_ms: u64,
        kind: Option<String>,
        on_progress_event: Option<Arc<dyn Fn(&str) + Send + Sync>>,
        work: Box<
            dyn FnOnce(
                    tokio::sync::watch::Receiver<bool>,
                    String,
                    Arc<dyn Fn(String) + Send + Sync>,
                    Option<Arc<dyn Fn(Value) + Send + Sync>>,
                ) -> BoxFuture<Result<Value>>
                + Send,
        >,
    ) -> Option<StartedBackground> {
        let mut guard = self.tasks.lock().unwrap();
        let active = guard.values().filter(|t| t.status == "running").count();
        if guard.contains_key(&task_id) || active >= self.max_tasks {
            return None;
        }
        let expires_at = deadline_after(max_lifetime_ms);
        let created_at = now();
        let (cancel_tx, cancel_rx) = tokio::sync::watch::channel(false);

        guard.insert(
            task_id.clone(),
            TaskState {
                task_id: task_id.clone(),
                conversation_id,
                turn_id,
                tool_name,
                allow_detach,
                expires_at: expires_at.clone(),
                created_at,
                status: "running".to_owned(),
                published: false,
                detached: false,
                progress: None,
                result_value: None,
                error_code: None,
                error_message: None,
                ready_value: None,
                done: false,
                cancel_tx,
                handle: None,
            },
        );
        drop(guard);

        let tasks_p = Arc::clone(&self.tasks);
        let notify_p = Arc::clone(&self.notify);
        let tid_p = task_id.clone();
        let report_progress: Arc<dyn Fn(String) + Send + Sync> = Arc::new(move |s: String| {
            let truncated: String = s.chars().take(512).collect();
            let mut should_emit = false;
            {
                let mut g = tasks_p.lock().unwrap();
                if let Some(t) = g.get_mut(&tid_p)
                    && t.status == "running"
                {
                    t.progress = Some(truncated.clone());
                    notify_p.notify_waiters();
                    should_emit = true;
                }
            }
            if should_emit
                && let Some(ref cb) = on_progress_event
            {
                cb(&truncated);
            }
        });

        let ready_cb: Option<Arc<dyn Fn(Value) + Send + Sync>> = if kind.as_deref() == Some("service") {
            let tasks_r = Arc::clone(&self.tasks);
            let notify_r = Arc::clone(&self.notify);
            let tid_r = task_id.clone();
            Some(Arc::new(move |val: Value| {
                let mut g = tasks_r.lock().unwrap();
                if let Some(t) = g.get_mut(&tid_r)
                    && t.status == "running"
                    && t.ready_value.is_none()
                {
                    t.ready_value = Some(val);
                    notify_r.notify_waiters();
                }
            }))
        } else {
            None
        };

        let tasks_run = Arc::clone(&self.tasks);
        let notify_run = Arc::clone(&self.notify);
        let tid_run = task_id.clone();
        let fut = work(cancel_rx, expires_at, report_progress, ready_cb);
        let handle = tokio::spawn(async move {
            let outcome = tokio::time::timeout(Duration::from_millis(max_lifetime_ms), fut).await;
            let mut g = tasks_run.lock().unwrap();
            if let Some(t) = g.get_mut(&tid_run) {
                match outcome {
                    Ok(Ok(val)) => {
                        t.status = "succeeded".to_owned();
                        t.result_value = Some(val);
                    }
                    Ok(Err(err)) => {
                        t.status = if err.code == "cancelled" {
                            "cancelled".to_owned()
                        } else {
                            "failed".to_owned()
                        };
                        t.error_code = Some(err.code);
                        t.error_message = Some("Background tool failed.".to_owned());
                    }
                    Err(_) => {
                        t.status = "timed_out".to_owned();
                        t.error_code = Some("tool-timeout".to_owned());
                        t.error_message = Some("Background task exceeded maxLifetimeMs.".to_owned());
                    }
                }
                t.done = true;
            }
            notify_run.notify_waiters();
        });
        {
            let mut g = self.tasks.lock().unwrap();
            if let Some(t) = g.get_mut(&task_id) {
                t.handle = Some(handle);
            } else {
                handle.abort();
            }
        }

        let tasks_fg = Arc::clone(&self.tasks);
        let notify_fg = Arc::clone(&self.notify);
        let tid_fg = task_id.clone();
        let foreground: BoxFuture<ForegroundOutcome> = Box::pin(async move {
            let deadline = tokio::time::Instant::now() + Duration::from_millis(foreground_timeout_ms);
            loop {
                let notified = notify_fg.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                {
                    let g = tasks_fg.lock().unwrap();
                    if let Some(t) = g.get(&tid_fg) {
                        if t.done {
                            if t.status == "succeeded" {
                                return ForegroundOutcome::Finished(
                                    t.result_value.clone().unwrap_or(Value::Null),
                                );
                            }
                            return ForegroundOutcome::Failed {
                                code: t
                                    .error_code
                                    .clone()
                                    .unwrap_or_else(|| "tool-error".to_owned()),
                                message: t
                                    .error_message
                                    .clone()
                                    .unwrap_or_else(|| "Background task failed.".to_owned()),
                            };
                        }
                        if let Some(ref rv) = t.ready_value {
                            return ForegroundOutcome::Ready(rv.clone());
                        }
                    } else {
                        return ForegroundOutcome::Failed {
                            code: "cancelled".to_owned(),
                            message: "Task vanished".to_owned(),
                        };
                    }
                }
                if tokio::time::timeout_at(deadline, notified).await.is_err() {
                    return ForegroundOutcome::Handoff;
                }
            }
        });

        let tasks_pub = Arc::clone(&self.tasks);
        let notify_pub = Arc::clone(&self.notify);
        let tid_pub = task_id;
        let publish = Box::new(move || {
            if let Some(t) = tasks_pub.lock().unwrap().get_mut(&tid_pub) {
                t.published = true;
                notify_pub.notify_waiters();
            }
        });

        Some(StartedBackground {
            foreground,
            publish,
        })
    }

    /// P1-11: Cancel & remove a foreground-aborted background task so it does not leak a capacity slot.
    pub(crate) async fn cancel_task(&self, task_id: &str) {
        let handle = {
            let mut g = self.tasks.lock().unwrap();
            if let Some(mut t) = g.remove(task_id) {
                let _ = t.cancel_tx.send(true);
                t.handle.take()
            } else {
                None
            }
        };
        if let Some(h) = handle {
            h.abort();
            let _ = h.await;
        }
        self.notify.notify_waiters();
    }

    pub(crate) async fn execute_tool(
        &self,
        conversation_id: &str,
        raw: &Value,
        call_cancel: &tokio::sync::watch::Receiver<bool>,
        batch_abort: &tokio::sync::watch::Receiver<bool>,
        session_cancel: &tokio::sync::watch::Receiver<bool>,
    ) -> Result<Value> {
        let action = raw["action"]
            .as_str()
            .ok_or_else(|| Error::new("invalid-arguments", 400))?;
        match action {
            "list" => {
                let g = self.tasks.lock().unwrap();
                let list: Vec<Value> = g
                    .values()
                    .filter(|t| t.published && t.conversation_id == conversation_id)
                    .map(TaskState::view)
                    .collect();
                Ok(json!({"tasks": list}))
            }
            "status" => {
                let tid = raw["taskId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let g = self.tasks.lock().unwrap();
                let t = g
                    .get(tid)
                    .filter(|t| t.published && t.conversation_id == conversation_id)
                    .ok_or_else(|| {
                        Error::new("background-task-not-found", 404)
                            .with_details(json!({"taskId": tid}))
                    })?;
                Ok(t.view())
            }
            "detach" => {
                let tid = raw["taskId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let mut g = self.tasks.lock().unwrap();
                let t = g
                    .get_mut(tid)
                    .filter(|t| t.published && t.conversation_id == conversation_id)
                    .ok_or_else(|| {
                        Error::new("background-task-not-found", 404)
                            .with_details(json!({"taskId": tid}))
                    })?;
                if !t.allow_detach {
                    return Err(Error::new("invalid-arguments", 400));
                }
                t.detached = true;
                let v = t.view();
                self.notify.notify_waiters();
                Ok(v)
            }
            "cancel" => {
                let tid = raw["taskId"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(|| Error::new("invalid-arguments", 400))?;
                let handle = {
                    let mut g = self.tasks.lock().unwrap();
                    let t = g
                        .get_mut(tid)
                        .filter(|t| t.published && t.conversation_id == conversation_id)
                        .ok_or_else(|| {
                            Error::new("background-task-not-found", 404)
                                .with_details(json!({"taskId": tid}))
                        })?;
                    let _ = t.cancel_tx.send(true);
                    t.handle.take()
                };
                if let Some(h) = handle {
                    h.abort();
                    let _ = h.await;
                }
                let mut g = self.tasks.lock().unwrap();
                let t = g.get_mut(tid).ok_or_else(|| {
                    Error::new("background-task-not-found", 404)
                        .with_details(json!({"taskId": tid}))
                })?;
                if !t.done {
                    t.status = "cancelled".to_owned();
                    t.error_code = Some("cancelled".to_owned());
                    t.done = true;
                }
                let v = t.view();
                self.notify.notify_waiters();
                Ok(v)
            }
            "wait" => {
                let timeout_ms = raw
                    .get("timeoutMs")
                    .and_then(Value::as_u64)
                    .unwrap_or(30_000);
                let target_ids: Vec<String> = if let Some(arr) = raw.get("taskIds").and_then(Value::as_array) {
                    arr.iter()
                        .map(|v| {
                            v.as_str()
                                .map(str::to_owned)
                                .ok_or_else(|| Error::new("invalid-arguments", 400))
                        })
                        .collect::<Result<Vec<_>>>()?
                } else if let Some(tid) = raw.get("taskId").and_then(Value::as_str) {
                    vec![tid.to_owned()]
                } else {
                    self.tasks
                        .lock()
                        .unwrap()
                        .values()
                        .filter(|t| t.published && t.conversation_id == conversation_id)
                        .map(|t| t.task_id.clone())
                        .collect()
                };
                if target_ids.is_empty() {
                    return Ok(json!({"status": "empty", "tasks": []}));
                }
                let deadline = tokio::time::Instant::now() + Duration::from_millis(timeout_ms);
                let mut cc = call_cancel.clone();
                let mut ba = batch_abort.clone();
                let mut sc = session_cancel.clone();
                loop {
                    let notified = self.notify.notified();
                    tokio::pin!(notified);
                    notified.as_mut().enable();
                    if *cc.borrow() || *ba.borrow() || *sc.borrow() {
                        return Err(Error::new("cancelled", 499));
                    }
                    let (settled, views) = {
                        let g = self.tasks.lock().unwrap();
                        let mut views = Vec::new();
                        let mut any_done = false;
                        for tid in &target_ids {
                            let t = g
                                .get(tid)
                                .filter(|t| t.published && t.conversation_id == conversation_id)
                                .ok_or_else(|| {
                                    Error::new("background-task-not-found", 404)
                                        .with_details(json!({"taskId": tid}))
                                })?;
                            if t.status != "running" {
                                any_done = true;
                            }
                            views.push(t.view());
                        }
                        (any_done, views)
                    };
                    if settled {
                        return Ok(json!({"status": "settled", "tasks": views}));
                    }
                    let now_i = tokio::time::Instant::now();
                    if now_i >= deadline {
                        let g = self.tasks.lock().unwrap();
                        let views: Vec<Value> = target_ids
                            .iter()
                            .filter_map(|tid| g.get(tid).map(TaskState::view))
                            .collect();
                        return Ok(json!({"status": "timed_out", "tasks": views}));
                    }
                    tokio::select! {
                        biased;
                        _ = wait_watch_true(&mut cc) => return Err(Error::new("cancelled", 499)),
                        _ = wait_watch_true(&mut ba) => return Err(Error::new("cancelled", 499)),
                        _ = wait_watch_true(&mut sc) => return Err(Error::new("cancelled", 499)),
                        _ = &mut notified => {}
                        _ = tokio::time::sleep_until(deadline) => {
                            let g = self.tasks.lock().unwrap();
                            let views: Vec<Value> = target_ids
                                .iter()
                                .filter_map(|tid| g.get(tid).map(TaskState::view))
                                .collect();
                            return Ok(json!({"status": "timed_out", "tasks": views}));
                        }
                    }
                }
            }
            _ => Err(Error::new("invalid-arguments", 400)),
        }
    }

    pub(crate) fn has_active_for_conversation(&self, conversation_id: &str) -> bool {
        let g = self.tasks.lock().unwrap();
        g.values()
            .any(|t| t.conversation_id == conversation_id && t.status == "running")
    }

    pub(crate) async fn stop_turn(&self, conversation_id: &str, turn_id: &str) {
        let handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut g = self.tasks.lock().unwrap();
            let mut out = Vec::new();
            for t in g.values_mut() {
                if t.conversation_id == conversation_id && t.turn_id == turn_id && !t.detached {
                    let _ = t.cancel_tx.send(true);
                    if let Some(h) = t.handle.take() {
                        h.abort();
                        out.push(h);
                    }
                }
            }
            out
        };
        for h in handles {
            let _ = h.await;
        }
    }

    /// Stop, cancel, and remove ALL background tasks owned by `conversation_id` (including
    /// `detached` tasks) cancel-safely so permanently closed conversations never leak slots.
    pub(crate) async fn stop_conversation(&self, conversation_id: &str) {
        self.stop_conversations(&[conversation_id.to_owned()]).await;
    }

    /// Cancel-safely stop, abort, and drain ALL background tasks across `conversation_ids`
    /// (including `detached` tasks). Removal, `cancel_tx`, `handle.abort()`, and waiter wakeup
    /// all happen synchronously BEFORE any `.await`; awaiting task exits runs inside a tracked
    /// drain task drained by `close()`, so dropping the caller future NEVER leaks un-aborted tasks.
    pub(crate) async fn stop_conversations(&self, conversation_ids: &[String]) {
        if conversation_ids.is_empty() {
            return;
        }
        let id_set: std::collections::HashSet<&str> =
            conversation_ids.iter().map(String::as_str).collect();
        let (had_any, handles): (bool, Vec<tokio::task::JoinHandle<()>>) = {
            let mut g = self.tasks.lock().unwrap();
            let mut out = Vec::new();
            let ids: Vec<String> = g
                .iter()
                .filter(|(_, t)| id_set.contains(t.conversation_id.as_str()))
                .map(|(id, _)| id.clone())
                .collect();
            let had_any = !ids.is_empty();
            for id in ids {
                if let Some(mut t) = g.remove(&id) {
                    let _ = t.cancel_tx.send(true);
                    if let Some(h) = t.handle.take() {
                        h.abort();
                        out.push(h);
                    }
                }
            }
            (had_any, out)
        };
        if had_any {
            self.notify.notify_waiters();
        }
        if handles.is_empty() {
            return;
        }
        let (done_tx, mut done_rx) = tokio::sync::watch::channel(false);
        let drain_handle = tokio::spawn(async move {
            for h in handles {
                let _ = h.await;
            }
            let _ = done_tx.send(true);
        });
        {
            let mut dg = self.draining.lock().unwrap();
            dg.retain(|h| !h.is_finished());
            dg.push(drain_handle);
        }
        while !*done_rx.borrow_and_update() {
            if done_rx.changed().await.is_err() {
                break;
            }
        }
    }

    pub(crate) async fn close(&self) {
        let handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut g = self.tasks.lock().unwrap();
            let mut out = Vec::new();
            for (_, mut t) in g.drain() {
                let _ = t.cancel_tx.send(true);
                if let Some(h) = t.handle.take() {
                    h.abort();
                    out.push(h);
                }
            }
            out
        };
        self.notify.notify_waiters();
        for h in handles {
            let _ = h.await;
        }
        let drain_handles: Vec<tokio::task::JoinHandle<()>> = {
            let mut dg = self.draining.lock().unwrap();
            std::mem::take(&mut *dg)
        };
        for h in drain_handles {
            let _ = h.await;
        }
    }
}

async fn wait_watch_true(rx: &mut tokio::sync::watch::Receiver<bool>) {
    loop {
        if *rx.borrow() {
            return;
        }
        if rx.changed().await.is_err() {
            std::future::pending::<()>().await;
        }
    }
}
