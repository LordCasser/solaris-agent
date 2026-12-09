//! Per-conversation handle and options (`ConversationHandle`, `CreateConversationOptions`, `ProbeOptions`).

use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::definitions::{
    ContentPart, ConversationConfigurePatch, EffortOverride, MaxOutputTokensOverride,
    SidebandToolsMode,
};
use crate::errors::{Error, Result};
use crate::observation::indexed::{
    MessageSummariesOptions, MessageSummaryPage, MessagesPage, MessagesPageOptions,
    ToolFactsByRefsOptions, ToolFactsByRefsResult, project_last_response_from_journal,
    project_tool_facts_by_refs,
};
use crate::observation::views::project_conversation_activity;
use crate::observation::watch::{WatchOptions, WatchStream};
use crate::records::attempt::UsageQuery;
use crate::records::conversation::ConversationToolPool;
use crate::runtime::execution::compaction::CompactOptions;
use crate::runtime::sideband::SidebandOptions;
use crate::session::directive::DirectiveOptions;
use crate::session::{PostToInboxOptions, Session};
use crate::surface::{SessionToolEntry, ToolListFilter};

/// Options for read-only [`ConversationHandle::probe_with`] inspection.
#[derive(Clone, Debug, Default)]
pub struct ProbeOptions {
    pub prompt: String,
    pub model: Option<String>,
    pub effort: Option<String>,
    pub output_schema: Option<Value>,
    pub tools_mode: Option<SidebandToolsMode>,
}

impl ProbeOptions {
    pub fn new(prompt: impl Into<String>) -> Self {
        Self {
            prompt: prompt.into(),
            ..Default::default()
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = Some(effort.into());
        self
    }

    pub fn with_output_schema(mut self, schema: Value) -> Self {
        self.output_schema = Some(schema);
        self
    }

    pub fn with_tools_mode(mut self, tools_mode: SidebandToolsMode) -> Self {
        self.tools_mode = Some(tools_mode);
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct CreateConversationOptions {
    pub profile_id: String,
    pub parent_id: Option<String>,
    pub conversation_id: Option<String>,
    pub retention: Option<String>,
    pub tools: Option<Vec<String>>,
    /// Optional explicit host-defined tool pool (ignored on `conversation_spawn` delegation,
    /// which always enforces strict monotonic convergence from parent's toolPool boundary).
    pub tool_pool: Option<ConversationToolPool>,
    pub model: Option<String>,
    pub effort: EffortOverride,
    pub max_output_tokens: MaxOutputTokensOverride,
    pub instructions: Option<String>,
    /// Optional named preset key in `profile.instruction_presets` (persisted as `activeBinding.instructionPreset`).
    pub instruction_preset: Option<String>,
    /// Optional initial Layer 3 pinned skill IDs (`None` -> `profile.knowledge.default_skills`; `Some(vec![])` clears all).
    pub skills: Option<Vec<String>>,
    pub metadata: Option<Value>,
    pub initial_tasks: Option<Vec<Value>>,
}

impl CreateConversationOptions {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            ..Default::default()
        }
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        self.model = Some(model.into());
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        self.effort = EffortOverride::Set(effort.into());
        self
    }

    pub fn clear_effort(mut self) -> Self {
        self.effort = EffortOverride::Clear;
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Set(max_output_tokens);
        self
    }

    pub fn clear_max_output_tokens(mut self) -> Self {
        self.max_output_tokens = MaxOutputTokensOverride::Clear;
        self
    }

    pub fn with_skills(mut self, skills: Vec<String>) -> Self {
        self.skills = Some(skills);
        self
    }

    pub fn with_instruction_preset(mut self, preset: impl Into<String>) -> Self {
        self.instruction_preset = Some(preset.into());
        self
    }
}

/// Public handle bound to one `conversationId` inside a `Session`.
#[derive(Clone)]
pub struct ConversationHandle {
    session: Arc<Session>,
    id: String,
}

impl std::fmt::Debug for ConversationHandle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ConversationHandle")
            .field("id", &self.id)
            .finish()
    }
}

impl ConversationHandle {
    pub(crate) fn new(session: Arc<Session>, id: String) -> Self {
        Self { session, id }
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn record(&self) -> Result<Value> {
        self.session.with_state(|st| {
            st.get_conversation(&self.id).ok_or_else(|| {
                Error::new("conversation-not-found", 404)
                    .with_details(json!({"conversationId": self.id}))
            })
        })
    }

    pub fn messages(&self) -> Result<Vec<Value>> {
        self.session.messages(Some(&self.id))
    }

    /// Indexed range pagination fixed to this conversation.
    pub fn messages_page(&self, mut options: MessagesPageOptions) -> Result<MessagesPage> {
        options.conversation_id = Some(self.id.clone());
        self.session.messages_page(options)
    }

    /// Zero-body-pread message outline pagination fixed to this conversation.
    pub fn message_summaries(
        &self,
        mut options: MessageSummariesOptions,
    ) -> Result<MessageSummaryPage> {
        options.conversation_id = Some(self.id.clone());
        self.session.message_summaries(options)
    }

    /// Batch O(k) tool fact lookup strictly scoped to this conversation (`call.conversationId == self.id`).
    pub fn tool_facts_by_refs(
        &self,
        call_refs: &[&str],
        options: ToolFactsByRefsOptions,
    ) -> Result<ToolFactsByRefsResult> {
        self.session.with_state(|st| {
            project_tool_facts_by_refs(
                &mut st.journal,
                self.session.artifacts_dir(),
                call_refs,
                &options,
                Some(&self.id),
            )
        })
    }

    pub fn turns(&self) -> Result<Vec<Value>> {
        self.session.turns(Some(&self.id))
    }

    pub fn activity(&self) -> Result<Value> {
        let phase = self.session.driver_phase(&self.id);
        let snap = self.session.surface_snapshot();
        self.session.with_state(|st| {
            Ok(project_conversation_activity(
                st.journal.working_set(),
                &self.id,
                phase.as_deref(),
                Some(&snap.profiles),
            ))
        })
    }

    pub fn context(&self) -> Result<Value> {
        self.session.context(Some(&self.id))
    }

    pub fn context_budget(&self) -> Result<Value> {
        self.session.context_budget(Some(&self.id))
    }

    pub fn response(&self) -> Result<Option<Value>> {
        self.session
            .with_state(|st| project_last_response_from_journal(&mut st.journal, &self.id))
    }

    pub fn task_board(&self) -> Result<Option<Value>> {
        self.session.task_board(Some(&self.id))
    }

    pub fn usage(&self, turn_id: Option<&str>) -> Result<Value> {
        self.session.usage(Some(&self.id), turn_id)
    }

    pub fn usage_query(&self, mut query: UsageQuery) -> Result<Value> {
        query.conversation_id = Some(self.id.clone());
        self.session.usage_query(query)
    }

    pub fn list_tools(&self, filter: Option<ToolListFilter>) -> Result<Vec<SessionToolEntry>> {
        self.session.list_tools(Some(&self.id), filter)
    }

    /// Subscribe to bounded live events scoped strictly to this conversation (inheriting server defaults).
    pub fn watch(&self) -> Result<WatchStream> {
        self.watch_with(WatchOptions::default())
    }

    /// Subscribe to bounded live events scoped strictly to this conversation with custom filter,
    /// coalescing, and queue budget options.
    pub fn watch_with(&self, mut options: WatchOptions) -> Result<WatchStream> {
        options.conversation_id = Some(self.id.clone());
        self.session.watch_with(options)
    }

    pub async fn submit(&self, content: &str, request_id: Option<&str>) -> Result<Value> {
        self.session
            .submit(content, Some(&self.id), request_id)
            .await
    }

    pub async fn submit_parts(
        &self,
        content: Vec<ContentPart>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        self.session
            .submit_parts(content, Some(&self.id), request_id)
            .await
    }

    pub async fn post_to_inbox(&self, mut opts: PostToInboxOptions) -> Result<Value> {
        opts.conversation_id = Some(self.id.clone());
        self.session.post_to_inbox(opts).await
    }

    pub async fn steer(
        &self,
        behaviors: Vec<Value>,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut options = DirectiveOptions::new();
        options.conversation_id = Some(self.id.clone());
        options.request_id = request_id.map(str::to_owned);
        self.session.directive("steer", behaviors, options).await
    }

    pub async fn steer_message(
        &self,
        content: &str,
        request_id: Option<&str>,
    ) -> Result<Value> {
        self.steer(
            vec![json!({"type": "message", "content": content})],
            request_id,
        )
        .await
    }

    pub async fn interrupt(
        &self,
        behaviors: Vec<Value>,
        mut options: DirectiveOptions,
    ) -> Result<Value> {
        options.conversation_id = Some(self.id.clone());
        self.session.directive("interrupt", behaviors, options).await
    }

    pub async fn directive(
        &self,
        control: &str,
        behaviors: Vec<Value>,
        mut options: DirectiveOptions,
    ) -> Result<Value> {
        options.conversation_id = Some(self.id.clone());
        self.session.directive(control, behaviors, options).await
    }

    pub async fn cancel(
        &self,
        cascade_children: bool,
        request_id: Option<&str>,
    ) -> Result<Value> {
        let mut options = DirectiveOptions::new();
        options.conversation_id = Some(self.id.clone());
        options.cascade_children = cascade_children;
        options.request_id = request_id.map(str::to_owned);
        options.reclaim_queued_inputs = Some(true);
        self.session.directive("cancel", Vec::new(), options).await
    }

    pub async fn resume(&self) -> Result<Value> {
        self.session.resume(Some(&self.id)).await
    }

    pub async fn compact(&self, options: Option<CompactOptions>) -> Result<Option<Value>> {
        self.session.compact(Some(&self.id), options).await
    }

    pub async fn sideband(&self, opts: SidebandOptions) -> Result<Option<Value>> {
        self.session.run_sideband_for(&self.id, opts).await
    }

    /// Pure read-only sideband inspection (zero writeback).
    pub async fn probe(
        &self,
        prompt: &str,
        model: Option<String>,
        effort: Option<String>,
        output_schema: Option<Value>,
    ) -> Result<Option<Value>> {
        self.probe_with(ProbeOptions {
            prompt: prompt.to_owned(),
            model,
            effort,
            output_schema,
            tools_mode: None,
        })
        .await
    }

    /// Pure read-only sideband inspection supporting configurable `tools_mode` (`Inherit | Disabled`).
    pub async fn probe_with(&self, probe: ProbeOptions) -> Result<Option<Value>> {
        let mut opts = SidebandOptions::new(probe.prompt);
        opts.purpose = "probe".to_owned();
        opts.model = probe.model;
        opts.effort = probe.effort;
        opts.output_schema = probe.output_schema;
        if let Some(tm) = probe.tools_mode {
            opts.tools_mode = tm;
        }
        opts.on_complete = None;
        self.session.run_sideband_for(&self.id, opts).await
    }

    pub async fn configure(&self, patch: ConversationConfigurePatch) -> Result<Value> {
        self.session
            .conversations()
            .configure(&self.id, patch)
            .await
    }

    /// Wait until this conversation alone has settled (not active, not closing, no in-flight
    /// compaction or sideband/probe, and no drainable queued directives or `wake == "always"` inbox
    /// entries), unaffected by busy siblings.
    pub async fn when_idle(&self, timeout: Option<Duration>) -> Result<()> {
        self.session.when_conversation_idle(&self.id, timeout).await
    }

    /// Irreversibly terminate this non-root conversation and its descendant subtree on the active branch.
    pub async fn terminate(&self) -> Result<Value> {
        self.session.conversations().terminate(&self.id).await
    }
}

