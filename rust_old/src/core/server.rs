//! Server process construction and per-directory session lifecycle.

use crate::{
    Error, Result,
    core::{
        context::messages::{identity_messages, model_messages},
        execution::{artifact_spec, budget, delegation::system_tools, model_catalog},
        projection::{page, page_limit},
        records::validation::{validate_changes, validate_records},
        session::Session,
        session::{Runtime, State, Stored, commit_locked, conversation_changes},
        storage::journal::Journal,
    },
    definitions::{
        channels::{Channel, Kind},
        identifier,
        providers::{model_parts, validate_provider},
        session_id,
        tools::{Tool, system_tool_name},
    },
    llm::{ChatCompletions, Protocol},
    util::{array, err, now, number, owned, principal, set, text, uid},
};
use async_trait::async_trait;
use serde_json::{Value, json};
use std::{
    collections::{HashMap, HashSet},
    path::{Path, PathBuf},
    sync::{Arc, Mutex, OnceLock},
    time::Duration,
};
use tokio::sync::{Semaphore, broadcast, watch};

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Authorization {
    Allowed,
    Denied,
    Unknown,
}
#[async_trait]
pub trait Authorizer: Send + Sync {
    async fn authorize(&self, access: Value) -> Authorization;
}
#[async_trait]
pub trait CredentialResolver: Send + Sync {
    async fn resolve(&self, principal: Value, reference: &str) -> Result<String>;
}

pub struct ServerOptions {
    pub data_dir: PathBuf,
    pub channels: Vec<Channel>,
    pub providers: Vec<Value>,
    pub registered_tools: Vec<Tool>,
    pub implementation_hashes: HashMap<String, String>,
    pub authorize: Arc<dyn Authorizer>,
    pub resolve_credential: Arc<dyn CredentialResolver>,
    pub protocol: Arc<dyn Protocol>,
    pub max_concurrent_requests: usize,
    pub max_waiting_requests: usize,
    pub max_concurrent_tools: usize,
    pub max_waiting_tools: usize,
    pub max_model_output_bytes: usize,
    pub max_artifact_bytes: usize,
    pub authorization_timeout_ms: u64,
}
impl ServerOptions {
    pub fn new(
        data_dir: PathBuf,
        channels: Vec<Channel>,
        providers: Vec<Value>,
        implementation_hashes: HashMap<String, String>,
        authorize: Arc<dyn Authorizer>,
        resolve_credential: Arc<dyn CredentialResolver>,
    ) -> Self {
        Self {
            data_dir,
            channels,
            providers,
            registered_tools: vec![],
            implementation_hashes,
            authorize,
            resolve_credential,
            protocol: Arc::new(ChatCompletions),
            max_concurrent_requests: 4,
            max_waiting_requests: 64,
            max_concurrent_tools: 4,
            max_waiting_tools: 64,
            max_model_output_bytes: 8192,
            max_artifact_bytes: 8 * 1024 * 1024,
            authorization_timeout_ms: 5000,
        }
    }
}
pub(crate) struct Permits {
    semaphore: Arc<Semaphore>,
    waiting: std::sync::atomic::AtomicUsize,
    capacity: usize,
}
impl Permits {
    fn new(count: usize, capacity: usize) -> Result<Self> {
        if count == 0 || capacity == 0 {
            return Err(err("invalid-limit"));
        }
        Ok(Self {
            semaphore: Arc::new(Semaphore::new(count)),
            waiting: std::sync::atomic::AtomicUsize::new(0),
            capacity,
        })
    }
    pub(crate) async fn acquire(&self) -> Result<tokio::sync::OwnedSemaphorePermit> {
        use std::sync::atomic::Ordering;
        if let Ok(permit) = self.semaphore.clone().try_acquire_owned() {
            return Ok(permit);
        }
        struct Waiting<'a>(&'a std::sync::atomic::AtomicUsize);
        impl Drop for Waiting<'_> {
            fn drop(&mut self) {
                self.0.fetch_sub(1, Ordering::SeqCst);
            }
        }
        let pending = self.waiting.fetch_add(1, Ordering::SeqCst);
        let _waiting = Waiting(&self.waiting);
        if pending >= self.capacity {
            return Err(Error::new("capacity", 429));
        }
        self.semaphore
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| Error::new("server-closed", 503))
    }
}
pub(crate) struct Inner {
    pub(crate) options: ServerOptions,
    pub(crate) channels: HashMap<String, Channel>,
    pub(crate) providers: HashMap<String, Value>,
    pub(crate) tools: HashMap<String, Tool>,
    pub(crate) sessions: tokio::sync::Mutex<HashMap<(String, String), Arc<Stored>>>,
    pub(crate) closed: std::sync::atomic::AtomicBool,
    pub(crate) closing: tokio::sync::Mutex<Option<Result<()>>>,
    pub(crate) requests: Permits,
    pub(crate) tool_permits: Permits,
    pub(crate) storage_gate: tokio::sync::RwLock<()>,
    pub(crate) volume_owner: std::sync::Mutex<Option<crate::core::storage::volume::VolumeOwner>>,
    #[cfg(test)]
    pub(crate) delete_cleanup_hook:
        tokio::sync::Mutex<Option<(Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>)>>,
}
#[derive(Clone)]
pub struct AgentServer(pub(crate) Arc<Inner>);
static VOLUMES: OnceLock<Mutex<HashSet<PathBuf>>> = OnceLock::new();
impl Drop for Inner {
    fn drop(&mut self) {
        VOLUMES
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .remove(&self.options.data_dir);
    }
}
impl AgentServer {
    pub async fn create(mut options: ServerOptions) -> Result<Self> {
        if options.authorization_timeout_ms == 0
            || options.max_model_output_bytes == 0
            || options.max_artifact_bytes == 0
        {
            return Err(err("invalid-limit"));
        }
        let data_dir = options.data_dir.clone();
        options.data_dir = tokio::task::spawn_blocking(move || -> Result<PathBuf> {
            std::fs::create_dir_all(&data_dir)?;
            Ok(std::fs::canonicalize(data_dir)?)
        })
        .await
        .expect("storage task panicked")?;
        let mut providers = HashMap::new();
        for provider in &options.providers {
            let checked = validate_provider(provider)?;
            if providers
                .insert(text(&checked["id"]).to_owned(), checked)
                .is_some()
            {
                return Err(err("duplicate-provider"));
            }
        }
        let mut channels = HashMap::new();
        for channel in &options.channels {
            if channels
                .insert(text(&channel.config["name"]).to_owned(), channel.clone())
                .is_some()
            {
                return Err(err("duplicate-channel"));
            }
        }
        if options.implementation_hashes.len() != channels.len()
            || channels.iter().any(|(name, _)| {
                options.implementation_hashes.get(name).is_none_or(|hash| {
                    hash.len() != 64
                        || !hash
                            .bytes()
                            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
                })
            })
        {
            return Err(err("invalid-implementation-hash"));
        }
        let mut tools = HashMap::new();
        for tool in &options.registered_tools {
            if system_tool_name(text(&tool.spec["name"])) {
                return Err(err("reserved-tool-name"));
            }
            if tools
                .insert(text(&tool.spec["name"]).to_owned(), tool.clone())
                .is_some()
            {
                return Err(err("duplicate-tool"));
            }
        }
        let requests = Permits::new(
            options.max_concurrent_requests,
            options.max_waiting_requests,
        )?;
        let tool_permits = Permits::new(options.max_concurrent_tools, options.max_waiting_tools)?;
        let inner = Arc::new(Inner {
            options,
            channels,
            providers,
            tools,
            sessions: tokio::sync::Mutex::new(HashMap::new()),
            closed: std::sync::atomic::AtomicBool::new(false),
            closing: tokio::sync::Mutex::new(None),
            requests,
            tool_permits,
            storage_gate: tokio::sync::RwLock::new(()),
            volume_owner: std::sync::Mutex::new(None),
            #[cfg(test)]
            delete_cleanup_hook: tokio::sync::Mutex::new(None),
        });
        let server = Self(inner);
        for channel in server.0.channels.values() {
            server.channel_snapshot(channel, false)?;
        }
        let data_dir = server.0.options.data_dir.clone();
        {
            let mut volumes = VOLUMES.get_or_init(Default::default).lock().unwrap();
            if !volumes.insert(data_dir.clone()) {
                return Err(Error::new("volume-already-open", 409)
                    .with_details(json!({"constraint":"storage-owner"})));
            }
        }
        match crate::core::storage::volume::VolumeOwner::acquire(&data_dir) {
            Ok(owner) => *server.0.volume_owner.lock().unwrap() = Some(owner),
            Err(error) => {
                VOLUMES
                    .get_or_init(Default::default)
                    .lock()
                    .unwrap()
                    .remove(&data_dir);
                return Err(error);
            }
        }
        Ok(server)
    }
    pub(crate) fn closed(&self) -> bool {
        self.0.closed.load(std::sync::atomic::Ordering::SeqCst)
    }
    pub(crate) fn channel_snapshot(
        &self,
        channel: &Channel,
        freeze_skill_files: bool,
    ) -> Result<Value> {
        let mut config = channel.config.clone();
        if freeze_skill_files {
            crate::core::records::options::freeze_skills(&mut config["configuration"])?;
        }
        let mut limits = json!({"timeoutMs":120000,"requestTimeoutMs":60000,"maxAttempts":2,"headroomTokens":1024,"maxTransitions":32,"maxQueuedInputs":16,"maxModelCalls":12,"maxToolCalls":24,"maxToolAttempts":2,"toolTimeoutMs":30000,"maxModelOutputBytes":self.0.options.max_model_output_bytes,"maxArtifactBytes":self.0.options.max_artifact_bytes});
        if let Some(overrides) = config["limits"].as_object() {
            for (k, v) in overrides {
                limits[k] = v.clone();
            }
        }
        config["limits"] = limits;
        if channel.kind == Kind::Generation {
            if channel.config["limits"].get("headroomTokens").is_none() {
                let (provider_id, model_id) = model_parts(&config["generate"]["model"])?;
                let provider = self
                    .0
                    .providers
                    .get(provider_id)
                    .ok_or_else(|| err("unknown-model"))?;
                let catalog = array(&provider["models"])
                    .into_iter()
                    .find(|m| m["id"] == model_id)
                    .ok_or_else(|| err("unknown-model"))?;
                config["limits"]["headroomTokens"] =
                    json!(1024_u64.max(number(&catalog["contextTokens"]).div_ceil(20)));
            }
            let role = self.lock_role(&config["generate"], &config["limits"])?;
            config["generate"] = role;
        } else {
            let roles = config["configurations"]
                .as_object()
                .ok_or_else(|| err("invalid-roles"))?
                .clone();
            for (k, v) in roles {
                config["configurations"][&k] = self.lock_role(&v, &config["limits"])?;
            }
        }
        if let Some(targets) = config["delegation"]["targets"].as_object().cloned() {
            for (name, role) in targets {
                config["delegation"]["targets"][&name] =
                    self.lock_role(&role, &config["limits"])?;
            }
        }
        crate::core::records::options::validate_effective(
            &config["configuration"],
            &config,
            &json!(self.0.providers.values().collect::<Vec<_>>()),
        )?;
        config["sessionConfigurationProviders"] =
            json!(self.0.providers.values().collect::<Vec<_>>());
        let mut tools = vec![artifact_spec()];
        for tool in &self.0.options.registered_tools {
            tools.push(tool.spec.clone());
        }
        config["registeredTools"] = json!(tools);
        for name in array(&config["tools"]) {
            if name != "read_artifact" && !self.0.tools.contains_key(text(&name)) {
                return Err(err("unknown-tool"));
            }
        }
        let configurations = config["configurations"]
            .as_object()
            .into_iter()
            .flat_map(|items| items.values())
            .chain(
                config["delegation"]["targets"]
                    .as_object()
                    .into_iter()
                    .flat_map(|items| items.values()),
            );
        for configuration in configurations {
            for name in array(&configuration["tools"]) {
                if name != "read_artifact" && !self.0.tools.contains_key(text(&name)) {
                    return Err(err("unknown-tool"));
                }
            }
        }
        for declaration in config["configuration"]["conversations"]
            .as_object()
            .into_iter()
            .flat_map(|items| items.values())
        {
            for name in array(&declaration["tools"]) {
                if name != "read_artifact" && !self.0.tools.contains_key(text(&name)) {
                    return Err(err("unknown-tool"));
                }
            }
        }
        Ok(config)
    }
    pub(crate) fn binding_compatible(
        &self,
        channel: &str,
        kind: &str,
        config: &Value,
        bound_hash: &str,
    ) -> bool {
        if self
            .0
            .options
            .implementation_hashes
            .get(channel)
            .is_none_or(|available| available != bound_hash)
            || self
                .0
                .channels
                .get(channel)
                .is_none_or(|definition| definition.kind.as_str() != kind)
        {
            return false;
        }
        let mut roles = if kind == "generation" {
            vec![config["generate"].clone()]
        } else {
            config["configurations"]
                .as_object()
                .map(|items| items.values().cloned().collect())
                .unwrap_or_default()
        };
        roles.extend(
            config["delegation"]["targets"]
                .as_object()
                .into_iter()
                .flat_map(|targets| targets.values().cloned()),
        );
        roles.iter().all(|role| {
            self.0.providers.get(text(&role["provider"]["id"])) == Some(&role["provider"])
        }) && array(&config["registeredTools"]).iter().all(|tool| {
            tool["name"] == "read_artifact"
                || self
                    .0
                    .tools
                    .get(text(&tool["name"]))
                    .is_some_and(|definition| definition.spec == *tool)
        })
    }
    fn lock_role(&self, role: &Value, limits: &Value) -> Result<Value> {
        let (provider_id, _) = model_parts(&role["model"])?;
        let provider = self
            .0
            .providers
            .get(provider_id)
            .ok_or_else(|| err("unknown-model"))?;
        let locked = set(role, "provider", provider.clone());
        let catalog = model_catalog(&locked)?;
        if number(&role["sampling"]["maxOutputTokens"]) > number(&catalog["maxOutputTokens"]) {
            return Err(err("invalid-budget"));
        }
        budget(&locked, limits)?;
        Ok(locked)
    }
    pub(crate) async fn allowed(&self, access: Value) -> Authorization {
        tokio::time::timeout(
            Duration::from_millis(self.0.options.authorization_timeout_ms),
            self.0.options.authorize.authorize(access),
        )
        .await
        .unwrap_or(Authorization::Unknown)
    }
    async fn require(&self, access: Value) -> Result<()> {
        match self.allowed(access).await {
            Authorization::Allowed => Ok(()),
            Authorization::Denied => Err(Error::new("forbidden", 403)),
            Authorization::Unknown => Err(Error::new("authorization-unavailable", 503)),
        }
    }
    pub(crate) async fn load(&self, channel: &str, id: &str) -> Result<Arc<Stored>> {
        let _storage = self.0.storage_gate.read().await;
        self.load_storage_locked(channel, id).await
    }
    async fn load_storage_locked(&self, channel: &str, id: &str) -> Result<Arc<Stored>> {
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        identifier(channel, false)?;
        session_id(id)?;
        let key = (channel.to_owned(), id.to_owned());
        if let Some(stored) = self.0.sessions.lock().await.get(&key).cloned() {
            return Ok(stored);
        }
        let folder = self
            .0
            .options
            .data_dir
            .join(channel)
            .join("sessions")
            .join(id);
        let path = folder.join("main.jsonl");
        let journal = tokio::task::spawn_blocking(move || {
            Journal::open_incremental(path, validate_records, validate_changes)
        })
        .await
        .expect("storage task panicked")?;
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        if let Some(init) = journal.records.get("init") {
            if init["sessionId"] != id || init["channel"] != channel {
                return Err(Error::new("corrupt-session", 503));
            }
        }
        let (notices, _) = broadcast::channel(32);
        let (signal, _) = watch::channel(false);
        let stored = Arc::new(Stored {
            server: Arc::downgrade(&self.0),
            folder,
            state: State::new(Runtime {
                journal,
                ready: false,
                blocked: "recovery-required".into(),
                deleted: false,
                epoch: 0,
                observer_generation: 0,
                worker: None,
                timer: None,
                partial: Value::Null,
                previews: HashMap::new(),
            }),
            notices,
            signal,
            resuming: tokio::sync::Mutex::new(()),
            child_jobs: tokio::sync::Mutex::new(HashMap::new()),
            active_calls: Arc::new(Mutex::new(HashSet::new())),
            active_requests: Arc::new(Mutex::new(HashSet::new())),
        });
        let mut sessions = self.0.sessions.lock().await;
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        Ok(sessions.entry(key).or_insert(stored).clone())
    }
    pub async fn create_session(
        &self,
        channel: &str,
        id: &str,
        owner: Value,
        metadata: Option<Value>,
    ) -> Result<Session> {
        principal(&owner)?;
        if metadata.as_ref().is_some_and(|value| !value.is_object()) {
            return Err(Error::new("invalid-metadata", 400));
        }
        let stored = self.load(channel, id).await?;
        if stored.init().await.is_some() {
            stored.require(&owner, "read", None).await?;
            return Ok(Session {
                stored,
                principal: owner,
                created: false,
            });
        }
        let definition = self
            .0
            .channels
            .get(channel)
            .ok_or_else(|| Error::new("unknown-channel", 404))?;
        let config = self.channel_snapshot(definition, true)?;
        let mut access = json!({"principal":owner,"channel":channel,"action":"create","sources":array(&config["knowledge"]).iter().map(|k|k["source"].clone()).collect::<Vec<_>>()});
        if definition.kind == Kind::Generation {
            access["model"] = config["generate"]["model"].clone();
        }
        self.require(access).await?;
        let implementation_hash = self
            .0
            .options
            .implementation_hashes
            .get(channel)
            .ok_or_else(|| err("invalid-implementation-hash"))?;
        let mut init = json!({"sessionId":id,"channel":channel,"kind":definition.kind.as_str(),"owner":owner,"config":config,"implementationHash":implementation_hash,"createdAt":now()});
        if let Some(metadata) = metadata {
            init["metadata"] = metadata;
        }
        let mut changes = vec![("init".into(), init.clone())];
        if definition.kind == Kind::Loop {
            changes.push(("loop".into(), json!({})));
        }
        if definition.kind == Kind::Interactive {
            let user_tools = stored
                .effective_tools(&config["configurations"]["main"], Some(&init))
                .await?;
            let role = &config["configurations"]["main"];
            let mut tools = user_tools.clone();
            tools.extend(system_tools(&config, 0));
            let c = json!({"id":uid(),"key":"main","configurationKey":"main","generation":0,"tools":tools,"birthTools":user_tools,"messageCount":0});
            changes.extend(conversation_changes(
                &c,
                identity_messages(
                    &config,
                    &c,
                    None,
                    model_messages(&config, role, &array(&c["tools"]), None, None),
                ),
            )?);
        }
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        let created = {
            let mut state = stored.state.lock().await;
            if self.closed() {
                return Err(Error::new("server-closed", 503));
            }
            if state.journal.records.contains_key("init") {
                false
            } else {
                state.blocking(|state| state.journal.repair_tail()).await?;
                commit_locked(&mut state, changes, &stored.notices).await?;
                true
            }
        };
        stored.require(&owner, "read", None).await?;
        if created {
            stored.resume().await?;
        }
        Ok(Session {
            stored,
            principal: owner,
            created,
        })
    }
    pub async fn open_session(&self, channel: &str, id: &str, principal: Value) -> Result<Session> {
        self.open_with_access(channel, id, principal, "read").await
    }
    pub async fn open_with_access(
        &self,
        channel: &str,
        id: &str,
        owner: Value,
        action: &str,
    ) -> Result<Session> {
        principal(&owner)?;
        let stored = self.load(channel, id).await?;
        let init = stored
            .init()
            .await
            .ok_or_else(|| Error::new("session-not-found", 404))?;
        if action != "read" {
            stored.require(&owner, action, None).await?;
        }
        let session = Session {
            stored,
            principal: owner,
            created: false,
        };
        if action == "read" {
            session
                .authorize_read(session.basic_read_access(&init)?)
                .await?;
        }
        Ok(session)
    }
    pub async fn delete_session(&self, channel: &str, id: &str, owner: Value) -> Result<()> {
        principal(&owner)?;
        let stored = self.load(channel, id).await?;
        let init = stored
            .init()
            .await
            .ok_or_else(|| Error::new("session-not-found", 404))?;
        if !owned(&owner, &init["owner"]) {
            return Err(Error::new("forbidden", 403));
        }
        self.require(json!({"principal":owner,"owner":init["owner"],"channel":channel,"action":"delete","sources":[]})).await?;
        let server = self.clone();
        let channel = channel.to_owned();
        let id = id.to_owned();
        tokio::spawn(async move { server.delete_loaded_session(&channel, &id, stored).await })
            .await
            .map_err(|_| Error::new("storage-failed", 503))?
    }

    async fn delete_loaded_session(
        &self,
        channel: &str,
        id: &str,
        stored: Arc<Stored>,
    ) -> Result<()> {
        // Authorization waits outside the lifecycle gate. Re-check identity after it returns so
        // a late decision for an old object cannot delete a newly created session with this ID.
        let _storage = self.0.storage_gate.write().await;
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        let key = (channel.to_owned(), id.to_owned());
        let current = self.0.sessions.lock().await.get(&key).cloned();
        if !current
            .as_ref()
            .is_some_and(|current| Arc::ptr_eq(current, &stored))
        {
            return Err(Error::new("session-not-found", 404));
        }

        let mut state = stored.state.lock().await;
        if state.deleted || state.journal.records.get("init").is_none() {
            return Err(Error::new("session-not-found", 404));
        }
        let records = &state.journal.records;
        let has_unfinished_input = records.iter().any(|(record_id, input)| {
            record_id.starts_with("input:") && input["terminal"].is_null()
        });
        let active_loop = records.get("loop").is_some_and(|loop_state| {
            loop_state["stoppedAt"].is_null() && !loop_state["first"].is_null()
        });
        let active_child = records.iter().any(|(record_id, conversation)| {
            record_id.starts_with("conversation:")
                && !conversation["parent"].is_null()
                && conversation["turn"]["terminal"].is_null()
                && !conversation["turn"].is_null()
        });
        let active_jobs = stored
            .child_jobs
            .lock()
            .await
            .values()
            .any(|job| !job.task.is_finished());
        let active_io = !stored.active_calls.lock().unwrap().is_empty()
            || !stored.active_requests.lock().unwrap().is_empty();
        let active_runtime = state
            .worker
            .as_ref()
            .is_some_and(|task| !task.is_finished())
            || state.timer.as_ref().is_some_and(|task| !task.is_finished());
        if has_unfinished_input
            || active_loop
            || active_child
            || active_jobs
            || active_io
            || active_runtime
        {
            return Err(Error::new("session-busy", 409));
        }

        let cleanup = stored
            .folder
            .parent()
            .and_then(Path::parent)
            .ok_or_else(|| Error::new("storage-failed", 503))?
            .join(format!(".session-cleanup-{}", uid()));
        let source = stored.folder.clone();
        let cleanup_result = state
            .blocking(move |runtime| {
                std::fs::rename(&source, &cleanup)
                    .map_err(|_| Error::new("storage-failed", 503))?;
                runtime.ready = false;
                runtime.blocked = "session-closed".into();
                runtime.deleted = true;
                runtime.epoch += 1;
                runtime.observer_generation += 1;
                runtime.partial = Value::Null;
                runtime.previews.clear();
                let closed = runtime.journal.close();
                Ok::<_, Error>((cleanup, closed))
            })
            .await?;
        let (worker, timer) = (state.worker.take(), state.timer.take());
        self.0.sessions.lock().await.remove(&key);
        drop(state);
        let _ = stored.signal.send_replace(true);
        let _ = stored.notices.send(json!({"type":"closed"}));
        stored.close_children().await;
        for task in [worker, timer].into_iter().flatten() {
            task.abort();
            let _ = task.await;
        }
        #[cfg(test)]
        if let Some((entered, release)) = self.0.delete_cleanup_hook.lock().await.take() {
            entered.notify_one();
            release.notified().await;
        }
        let cleanup_error = cleanup_result.1.err();
        let path = cleanup_result.0;
        let removed = tokio::task::spawn_blocking(move || std::fs::remove_dir_all(path))
            .await
            .expect("cleanup task panicked");
        if cleanup_error.is_some() || removed.is_err() {
            return Err(Error::new("storage-failed", 503));
        }
        Ok(())
    }
    fn ids(&self, channel: Option<&str>) -> Result<Vec<(String, String)>> {
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        let folders = if let Some(name) = channel {
            identifier(name, false)?;
            vec![self.0.options.data_dir.join(name)]
        } else {
            std::fs::read_dir(&self.0.options.data_dir)?
                .filter_map(|e| e.ok().map(|e| e.path()))
                .collect()
        };
        let mut ids = vec![];
        for folder in folders {
            if let Ok(entries) = std::fs::read_dir(folder.join("sessions")) {
                for e in entries {
                    let p = e?.path();
                    if p.is_dir() {
                        ids.push((
                            folder.file_name().unwrap().to_string_lossy().into_owned(),
                            p.file_name().unwrap().to_string_lossy().into_owned(),
                        ));
                    }
                }
            }
        }
        ids.sort();
        Ok(ids)
    }
    pub async fn recover(&self) -> Result<()> {
        let storage = self.0.storage_gate.read().await;
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        let server = self.clone();
        let ids = tokio::task::spawn_blocking(move || server.ids(None))
            .await
            .expect("storage task panicked")?;
        let mut sessions = Vec::with_capacity(ids.len());
        for (channel, id) in ids {
            sessions.push(self.load_storage_locked(&channel, &id).await?);
        }
        drop(storage);
        for stored in sessions {
            let initialized = {
                let state = stored.state.lock().await;
                !state.deleted && state.journal.records.contains_key("init")
            };
            if !initialized {
                continue;
            }
            match stored.resume().await {
                Err(error) if error.code == "session-closed" => continue,
                result => result?,
            }
        }
        Ok(())
    }
    pub async fn close(&self) -> Result<()> {
        let mut closing = self.0.closing.lock().await;
        if let Some(result) = &*closing {
            return result.clone();
        }
        self.0
            .closed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let _storage = self.0.storage_gate.write().await;
        let sessions = self
            .0
            .sessions
            .lock()
            .await
            .values()
            .cloned()
            .collect::<Vec<_>>();
        let mut result = Ok(());
        for stored in sessions {
            stored.close().await;
            let closed = stored
                .state
                .lock()
                .await
                .blocking(|state| state.journal.close())
                .await;
            if result.is_ok() {
                result = closed;
            }
        }
        self.0.volume_owner.lock().unwrap().take();
        VOLUMES
            .get_or_init(Default::default)
            .lock()
            .unwrap()
            .remove(&self.0.options.data_dir);
        *closing = Some(result.clone());
        result
    }
}
impl AgentServer {
    pub async fn list_sessions(
        &self,
        channel: &str,
        owner: Value,
        limit: usize,
        cursor: Option<&str>,
    ) -> Result<Value> {
        page_limit(limit)?;
        let mut items = vec![];
        let storage = self.0.storage_gate.read().await;
        if self.closed() {
            return Err(Error::new("server-closed", 503));
        }
        let server = self.clone();
        let channel_name = channel.to_owned();
        let ids = tokio::task::spawn_blocking(move || server.ids(Some(&channel_name)))
            .await
            .expect("storage task panicked")?;
        drop(storage);
        for (ch, id) in ids {
            let stored = self.load(&ch, &id).await?;
            if let Some(init) = stored.init().await.filter(|i| owned(&owner, &i["owner"])) {
                items.push((init, stored));
            }
        }
        items.sort_by_key(|(init, _)| {
            (
                number(&init["createdAt"]),
                text(&init["sessionId"]).to_owned(),
            )
        });
        let start = if let Some(cursor) = cursor {
            items
                .iter()
                .position(|(init, _)| init["sessionId"] == cursor)
                .ok_or_else(|| err("invalid-cursor"))?
                + 1
        } else {
            0
        };
        let mut visible = vec![];
        for (_, stored) in items.into_iter().skip(start) {
            match (Session {
                stored,
                principal: owner.clone(),
                created: false,
            })
            .view()
            .await
            {
                Ok(view) => visible.push(view),
                Err(e) if e.code == "forbidden" => {}
                Err(e) => return Err(e),
            }
            if visible.len() > limit {
                break;
            }
        }
        Ok(page(visible, limit, "sessionId"))
    }
}
