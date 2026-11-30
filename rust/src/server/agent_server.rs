//! In-process AgentServer: Profile/Provider/Tool assembly, VolumeLock ownership, and Session lifecycle.

use std::collections::{BTreeMap, HashMap};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use serde_json::{Value, json};

use crate::core::model::selection::lookup_catalog_model;
use crate::definitions::provider::validate_provider;
use crate::definitions::{McpToolSource, ProfileDefinition, ToolDefinition};
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::records::binding::{BINDING_KEY, binding_record};
use crate::records::conversation::{
    SESSION_META_KEY, conversation_change, session_meta_change,
};
use crate::server::implementation::compute_session_implementation_hash;
use crate::session::timeline_commit::{commit_with_timeline, point_ready};
use crate::session::{CredentialResolverFn, InteractionCallbackFn, Session};
use crate::storage::{Journal, VolumeLock, remove_index_directory};
use crate::util::ids::new_ref;
use crate::util::time::now;

fn valid_session_id(id: &str) -> bool {
    let bytes = id.as_bytes();
    if bytes.is_empty() || bytes.len() > 128 {
        return false;
    }
    bytes[0].is_ascii_alphanumeric()
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(*b, b'_' | b'.' | b'-'))
}

pub struct AgentServerOptions {
    pub data_dir: PathBuf,
    pub profiles: Vec<ProfileDefinition>,
    pub providers: Vec<Value>,
    pub registered_tools: Vec<ToolDefinition>,
    pub mcp_sources: Vec<McpToolSource>,
    pub resolve_credential: Option<CredentialResolverFn>,
    pub protocol: Option<Arc<dyn Protocol>>,
    pub on_interaction: Option<InteractionCallbackFn>,
}

impl AgentServerOptions {
    pub fn new(
        data_dir: impl Into<PathBuf>,
        profiles: Vec<ProfileDefinition>,
        providers: Vec<Value>,
    ) -> Self {
        Self {
            data_dir: data_dir.into(),
            profiles,
            providers,
            registered_tools: Vec::new(),
            mcp_sources: Vec::new(),
            resolve_credential: None,
            protocol: None,
            on_interaction: None,
        }
    }
}

#[derive(Clone, Debug, Default)]
pub struct CreateSessionOptions {
    pub profile_id: String,
    pub session_id: Option<String>,
    pub metadata: Option<Value>,
}

impl CreateSessionOptions {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            session_id: None,
            metadata: None,
        }
    }
}

/// In-process Solaris Agent host holding exclusive VolumeLock and Session registry.
pub struct AgentServer {
    data_dir: PathBuf,
    sessions_dir: PathBuf,
    lock: Mutex<Option<VolumeLock>>,
    profiles: BTreeMap<String, ProfileDefinition>,
    providers: BTreeMap<String, Value>,
    registered_tools: BTreeMap<String, ToolDefinition>,
    resolve_credential: CredentialResolverFn,
    protocol: Option<Arc<dyn Protocol>>,
    on_interaction: Option<InteractionCallbackFn>,
    open_sessions: Arc<Mutex<HashMap<String, Arc<Session>>>>,
    #[cfg(feature = "mcp")]
    mcp_connections: Mutex<Vec<Arc<crate::core::tool::mcp::McpConnection>>>,
    closed: AtomicBool,
}

impl AgentServer {
    fn ensure_open(&self) -> Result<()> {
        if self.closed.load(Ordering::SeqCst) {
            return Err(Error::new("server-closed", 503));
        }
        Ok(())
    }

    fn session_path(&self, session_id: &str) -> Result<PathBuf> {
        if !valid_session_id(session_id) {
            return Err(Error::new("invalid-session-id", 400)
                .with_details(json!({"sessionId": session_id})));
        }
        Ok(self.sessions_dir.join(format!("{session_id}.jsonl")))
    }

    pub fn data_dir(&self) -> &Path {
        &self.data_dir
    }

    pub fn list_sessions(&self) -> Result<Vec<String>> {
        self.ensure_open()?;
        let mut out = Vec::new();
        if let Ok(entries) = fs::read_dir(&self.sessions_dir) {
            for entry in entries.flatten() {
                let p = entry.path();
                if p.extension().and_then(|e| e.to_str()) == Some("jsonl")
                    && let Some(stem) = p.file_stem().and_then(|s| s.to_str())
                {
                    out.push(stem.to_owned());
                }
            }
        }
        out.sort();
        Ok(out)
    }

    /// Create a new durable Session initialized with root `main` Conversation and start safePoint (P2-4 atomic batch!).
    pub async fn create_session(&self, opts: CreateSessionOptions) -> Result<Arc<Session>> {
        self.ensure_open()?;
        let profile = self.profiles.get(&opts.profile_id).ok_or_else(|| {
            Error::new("unknown-profile", 404).with_details(json!({"profileId": opts.profile_id}))
        })?;
        let sid = opts.session_id.unwrap_or_else(new_ref);
        let path = self.session_path(&sid)?;
        if self.open_sessions.lock().unwrap().contains_key(&sid) || path.exists() {
            return Err(
                Error::new("session-already-exists", 409).with_details(json!({"sessionId": sid}))
            );
        }
        if let Some(ref m) = opts.metadata
            && (!m.is_object() || m.to_string().len() > 16_384)
        {
            return Err(Error::new("invalid-input", 400).with_details(json!({"field": "metadata"})));
        }

        let mut journal = Journal::open(&path)?;
        let stamp = now();
        let impl_hash = compute_session_implementation_hash(
            &opts.profile_id,
            &self.profiles,
            &self.providers,
            &self.registered_tools,
            std::slice::from_ref(&opts.profile_id),
        );
        let mut meta_rec = json!({
            "sessionId": sid,
            "rootProfileId": opts.profile_id,
            "foregroundConversationId": "main",
            "createdAt": stamp,
            "updatedAt": stamp,
        });
        let root_metadata = opts.metadata.clone();
        if let Some(m) = opts.metadata {
            meta_rec["metadata"] = m;
        }

        let allow_ask = profile
            .human_interaction
            .as_ref()
            .is_some_and(|h| h.allow_ask_user);
        let mut active_binding = json!({
            "model": profile.models.default,
            "tools": profile.tools,
            "instructions": profile.instructions,
            "allowAskUser": allow_ask,
            "loadedSkills": [],
        });
        if let Some(ref eff) = profile.models.default_effort {
            active_binding["effort"] = json!(eff);
        }
        if let Some(mo) = profile.models.max_output_tokens {
            active_binding["maxOutputTokens"] = json!(mo);
        }
        if let Some(td) = profile.limits.turn_duration_ms {
            active_binding["turnDurationMs"] = json!(td);
        }

        let own_max_depth = profile
            .delegation
            .as_ref()
            .map(|d| d.max_depth)
            .unwrap_or(0);
        let initial_branch_id = new_ref();
        let mut root_conv = json!({
            "conversationId": "main",
            "parentId": Value::Null,
            "depth": 0,
            "remainingDepth": own_max_depth,
            "profileKey": opts.profile_id,
            "retention": profile.retention.as_str(),
            "lifecycle": "idle",
            "activeBranchId": initial_branch_id,
            "birthTools": profile.tools,
            "discoveredTools": [],
            "activeBinding": active_binding,
            "stagedBackfills": [],
            "messageCount": 0,
            "createdAt": stamp,
            "updatedAt": stamp,
        });
        if let Some(m) = root_metadata {
            root_conv["metadata"] = m;
        }

        // P2-4: Single atomic initial batch including root conversation, binding, and initial timeline branch!
        if let Err(err) = commit_with_timeline(
            &mut journal,
            &[
                session_meta_change(meta_rec),
                json!({"id": BINDING_KEY, "value": binding_record(&impl_hash, &stamp)}),
                conversation_change(root_conv),
            ],
            "conversation-start",
            true,
            Some(&initial_branch_id),
        ) {
            journal.close();
            return Err(err);
        }

        let map_ref = Arc::clone(&self.open_sessions);
        let on_close = Arc::new(move |closed_id: &str| {
            map_ref.lock().unwrap().remove(closed_id);
        });
        let session = Session::new(
            sid.clone(),
            journal,
            self.profiles.clone(),
            self.providers.clone(),
            self.registered_tools.clone(),
            Arc::clone(&self.resolve_credential),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_close),
        );
        self.open_sessions
            .lock()
            .unwrap()
            .insert(sid, Arc::clone(&session));
        Ok(session)
    }

    /// Open an existing session from disk (cold replay via Journal).
    pub async fn open_session(&self, session_id: &str) -> Result<Arc<Session>> {
        self.ensure_open()?;
        if let Some(existing) = self.open_sessions.lock().unwrap().get(session_id).cloned() {
            return Ok(existing);
        }
        let path = self.session_path(session_id)?;
        if !path.is_file() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        let mut journal = Journal::open(&path)?;
        if !journal.records().contains_key(SESSION_META_KEY) {
            journal.close();
            return Err(Error::new("corrupt-session", 503));
        }
        let map_ref = Arc::clone(&self.open_sessions);
        let on_close = Arc::new(move |closed_id: &str| {
            map_ref.lock().unwrap().remove(closed_id);
        });
        let session = Session::new(
            session_id.to_owned(),
            journal,
            self.profiles.clone(),
            self.providers.clone(),
            self.registered_tools.clone(),
            Arc::clone(&self.resolve_credential),
            self.protocol.clone(),
            self.on_interaction.clone(),
            Some(on_close),
        );
        self.open_sessions
            .lock()
            .unwrap()
            .insert(session_id.to_owned(), Arc::clone(&session));
        Ok(session)
    }

    /// Delete a quiescent session's journal, artifacts, and index files; reject busy live OR cold sessions with 409 session-busy (P1-1, R2-P2-5).
    pub async fn delete_session(&self, session_id: &str) -> Result<()> {
        self.ensure_open()?;
        let path = self.session_path(session_id)?;
        let opened = self.open_sessions.lock().unwrap().get(session_id).cloned();
        if let Some(sess) = opened {
            sess.reserve_for_deletion()?;
            sess.close().await;
        } else {
            if !path.exists() {
                return Err(Error::new("session-not-found", 404)
                    .with_details(json!({"sessionId": session_id})));
            }
            let mut journal = Journal::open(&path)?;
            let ready = point_ready(journal.records());
            journal.close();
            if !ready {
                return Err(Error::new("session-busy", 409)
                    .with_details(json!({"sessionId": session_id})));
            }
        }
        if !path.exists() {
            return Err(Error::new("session-not-found", 404)
                .with_details(json!({"sessionId": session_id})));
        }
        let _ = fs::remove_file(&path);
        let stem = path.file_stem().unwrap_or_default().to_string_lossy();
        let artifacts = path.with_file_name(format!("{stem}.artifacts"));
        if artifacts.exists() {
            let _ = fs::remove_dir_all(&artifacts);
        }
        let _ = remove_index_directory(&path);
        Ok(())
    }

    pub async fn close(&self) {
        if self.closed.swap(true, Ordering::SeqCst) {
            return;
        }
        let sessions: Vec<Arc<Session>> = self
            .open_sessions
            .lock()
            .unwrap()
            .drain()
            .map(|(_, s)| s)
            .collect();
        for s in sessions {
            s.close().await;
        }
        #[cfg(feature = "mcp")]
        {
            let conns: Vec<Arc<crate::core::tool::mcp::McpConnection>> =
                std::mem::take(&mut *self.mcp_connections.lock().unwrap());
            for conn in conns {
                conn.close().await;
            }
        }
        if let Some(mut lk) = self.lock.lock().unwrap().take() {
            lk.close();
        }
    }
}

/// Validate Profiles, Providers, Tools, and optional MCP sources, acquire VolumeLock, and return AgentServer.
pub fn create_agent_server(opts: AgentServerOptions) -> Result<AgentServer> {
    if opts.profiles.is_empty() {
        return Err(Error::new("invalid-profile", 400)
            .with_details(json!({"reason": "profiles-required"})));
    }
    if opts.providers.is_empty() {
        return Err(Error::new("invalid-provider", 400)
            .with_details(json!({"reason": "providers-required"})));
    }

    // Validate providers
    let mut provider_map: BTreeMap<String, Value> = BTreeMap::new();
    for raw_prov in &opts.providers {
        let prov = validate_provider(raw_prov)?;
        let pid = prov["id"].as_str().unwrap_or_default().to_owned();
        if provider_map.contains_key(&pid) {
            return Err(
                Error::new("invalid-provider", 400).with_details(json!({"duplicate": pid})),
            );
        }
        provider_map.insert(pid, prov);
    }

    // Index registered domain tools + connected MCP sources
    let mut tool_map: BTreeMap<String, ToolDefinition> = BTreeMap::new();
    for tdef in opts.registered_tools {
        if tool_map.contains_key(&tdef.name) {
            return Err(
                Error::new("invalid-tool", 400).with_details(json!({"duplicate": tdef.name})),
            );
        }
        tool_map.insert(tdef.name.clone(), tdef);
    }
    #[cfg(feature = "mcp")]
    let mut mcp_connections: Vec<Arc<crate::core::tool::mcp::McpConnection>> = Vec::new();
    for source in opts.mcp_sources {
        let converted = crate::definitions::mcp_tool::convert_face(&source)?;
        #[cfg(feature = "mcp")]
        if let Some(conn) = source.connection {
            mcp_connections.push(conn);
        }
        for tdef in converted {
            if tool_map.contains_key(&tdef.name) {
                return Err(
                    Error::new("invalid-tool", 400).with_details(json!({"duplicate": tdef.name})),
                );
            }
            tool_map.insert(tdef.name.clone(), tdef);
        }
    }

    // Index & cross-validate profiles
    let mut profile_map: BTreeMap<String, ProfileDefinition> = BTreeMap::new();
    for prof in opts.profiles {
        if profile_map.contains_key(&prof.id) {
            return Err(
                Error::new("invalid-profile", 400).with_details(json!({"duplicate": prof.id})),
            );
        }
        profile_map.insert(prof.id.clone(), prof);
    }

    for prof in profile_map.values() {
        // Validate default model against profile.models.maxOutputTokens.
        let (_, def_entry) = lookup_catalog_model(&provider_map, &prof.models.default)?;
        if let Some(max_out) = prof.models.max_output_tokens
            && max_out > def_entry["maxOutputTokens"].as_u64().unwrap_or(0)
        {
            return Err(Error::new("invalid-profile", 400)
                .with_details(json!({"field": "models.maxOutputTokens"})));
        }
        // P1-12: Verify secondary allowed models & compaction.model exist in catalog without rejecting
        // smaller compaction/fallback models whose own ceiling is clamped at dispatch time!
        if let Some(ref allowed) = prof.models.allowed {
            for mkey in allowed {
                let _ = lookup_catalog_model(&provider_map, mkey)?;
            }
        }
        if let Some(cm) = prof
            .context
            .as_ref()
            .and_then(|c| c.compaction.as_ref())
            .and_then(|c| c.model.as_deref())
        {
            let _ = lookup_catalog_model(&provider_map, cm)?;
        }
        if let Some(ref def_eff) = prof.models.default_effort {
            let (_, def_entry) = lookup_catalog_model(&provider_map, &prof.models.default)?;
            let supported = def_entry
                .get("reasoningEfforts")
                .and_then(Value::as_array)
                .is_some_and(|arr| arr.iter().any(|v| v.as_str() == Some(def_eff.as_str())));
            if !supported {
                return Err(
                    Error::new("effort-not-allowed", 400).with_details(json!({"effort": def_eff})),
                );
            }
        }
        for tname in &prof.tools {
            if !tool_map.contains_key(tname) {
                return Err(Error::new("unknown-tool", 400)
                    .with_details(json!({"profile": prof.id, "tool": tname})));
            }
        }
        if let Some(ref deleg) = prof.delegation {
            for target_pid in &deleg.allowed_profiles {
                if !profile_map.contains_key(target_pid) {
                    return Err(Error::new("unknown-profile", 400)
                        .with_details(json!({"profile": prof.id, "target": target_pid})));
                }
            }
        }
    }

    fs::create_dir_all(&opts.data_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let sessions_dir = opts.data_dir.join("sessions");
    fs::create_dir_all(&sessions_dir).map_err(|_| Error::new("storage-failed", 503))?;
    let lock = VolumeLock::acquire(&opts.data_dir)?;

    let resolve_credential = opts.resolve_credential.unwrap_or_else(|| {
        Arc::new(|_ref: String| Box::pin(async { Ok("dummy-credential".to_owned()) }))
    });

    Ok(AgentServer {
        data_dir: opts.data_dir,
        sessions_dir,
        lock: Mutex::new(Some(lock)),
        profiles: profile_map,
        providers: provider_map,
        registered_tools: tool_map,
        resolve_credential,
        protocol: opts.protocol,
        on_interaction: opts.on_interaction,
        open_sessions: Arc::new(Mutex::new(HashMap::new())),
        #[cfg(feature = "mcp")]
        mcp_connections: Mutex::new(mcp_connections),
        closed: AtomicBool::new(false),
    })
}

#[cfg(all(test, feature = "mcp"))]
mod mcp_tests {
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, Ordering};

    use serde_json::{Map, Value, json};

    use crate::core::tool::mcp::{
        McpCallResult, McpClient, McpConnection, McpContent, McpDeclaredSource, McpToolListing,
        McpToolPage,
    };
    use crate::definitions::{ProfileOptions, define_mcp_tools, define_profile};
    use crate::errors::Result;
    use crate::server::{AgentServerOptions, create_agent_server};

    struct FakeMcpClient {
        closed: Arc<AtomicBool>,
    }

    impl McpClient for FakeMcpClient {
        fn close(&self) -> Pin<Box<dyn Future<Output = ()> + Send + '_>> {
            let c = Arc::clone(&self.closed);
            Box::pin(async move {
                c.store(true, Ordering::SeqCst);
            })
        }

        fn list_tools(
            &self,
            _cursor: Option<String>,
        ) -> Pin<Box<dyn Future<Output = Result<McpToolPage>> + Send + '_>> {
            Box::pin(async {
                Ok(McpToolPage {
                    tools: vec![],
                    next_cursor: None,
                })
            })
        }

        fn call_tool(
            &self,
            name: &str,
            arguments: Option<Map<String, Value>>,
        ) -> Pin<Box<dyn Future<Output = Result<McpCallResult>> + Send + '_>> {
            let n = name.to_owned();
            Box::pin(async move {
                if n == "fail_op" {
                    return Ok(McpCallResult {
                        is_error: true,
                        content: vec![McpContent::Text("upstream-mcp-boom".to_owned())],
                    });
                }
                let v = arguments
                    .and_then(|m| m.get("x").cloned())
                    .unwrap_or(json!("ok"));
                Ok(McpCallResult {
                    is_error: false,
                    content: vec![McpContent::Text(format!("mcp:{v}"))],
                })
            })
        }
    }

    #[tokio::test]
    async fn mcp_source_error_details_and_agent_server_close_lifecycle() {
        let dir = tempfile::tempdir().unwrap();
        let closed = Arc::new(AtomicBool::new(false));
        let client = Arc::new(FakeMcpClient {
            closed: Arc::clone(&closed),
        });
        let conn = Arc::new(McpConnection {
            source: McpDeclaredSource {
                command: vec!["fake-mcp".into()],
                env: None,
                name_prefix: "ext".into(),
            },
            server_id: "fake".into(),
            client,
            tools: vec![
                McpToolListing {
                    name: "echo_op".into(),
                    description: Some("Echo via MCP".into()),
                    input_schema: Some(json!({"type": "object"})),
                },
                McpToolListing {
                    name: "fail_op".into(),
                    description: Some("Fail via MCP".into()),
                    input_schema: Some(json!({"type": "object"})),
                },
            ],
        });
        let mut src = define_mcp_tools(vec!["fake-mcp".into()], None, "ext").unwrap();
        src.connection = Some(conn);

        let mut p = ProfileOptions::new("main", "MCP test", "prov/fast");
        p.tools = vec!["ext_echo_op".into(), "ext_fail_op".into()];

        let provider = json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://api.example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "k"},
            "models": [{"id": "fast", "contextTokens": 32_000, "maxOutputTokens": 4_000}],
        });

        let mut opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p).unwrap()],
            vec![provider],
        );
        opts.mcp_sources = vec![src];
        let srv = create_agent_server(opts).unwrap();

        // Exercise fail_op directly to verify is_error preserves upstream message in Error.details (P2-3)!
        let fail_tool = srv.registered_tools.get("ext_fail_op").unwrap();
        let (_, cancel_rx) = tokio::sync::watch::channel(false);
        let ctx = crate::definitions::ToolContext {
            session_id: "s".into(),
            conversation_id: "main".into(),
            parent_conversation_id: None,
            depth: 0,
            profile_key: "main".into(),
            conversation_metadata: None,
            turn_id: "t".into(),
            call_id: "c".into(),
            call_ref: "cr".into(),
            name: "ext_fail_op".into(),
            cancel: cancel_rx,
            heartbeat: None,
            expires_at: None,
            report_progress: None,
            ready: None,
        };
        let err = (fail_tool.execute)(json!({}), ctx).await.unwrap_err();
        assert_eq!(err.code, "tool-failed");
        assert_eq!(
            err.details.unwrap()["message"],
            json!("upstream-mcp-boom")
        );

        assert!(!closed.load(Ordering::SeqCst));
        srv.close().await;
        assert!(
            closed.load(Ordering::SeqCst),
            "AgentServer::close MUST close retained McpConnection handles (P2-3)"
        );
    }
}
