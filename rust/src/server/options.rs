//! Public configuration and request option structs for [`super::AgentServer`]:
//! [`AgentServerOptions`], [`CreateSessionOptions`], and [`ForkSessionOptions`].

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::sync::Arc;

use serde_json::Value;

use crate::definitions::skill::SkillDefinition;
use crate::definitions::{
    EffortOverride, MaxOutputTokensOverride, McpToolSource, ProfileDefinition, ResolveSpawnFn,
    ToolDefinition,
};
use crate::llm::Protocol;
use crate::observation::watch::WatchServerOptions;
use crate::runtime::interaction::InteractionCallbackFn;
use crate::runtime::model_error_policy::ModelErrorPolicy;
use crate::session::CredentialResolverFn;
use crate::storage::{StorageLayout, StorageLockScope, StorageOptions};
use crate::surface::{BindingFallbackPolicy, SkillLoader, ToolGroupUpdate};

/// Options for cloning a quiescent session or historical safePoint via [`super::AgentServer::fork_session`].
#[derive(Clone, Debug, Default)]
pub struct ForkSessionOptions {
    pub point_id: Option<String>,
    pub new_session_id: Option<String>,
    pub metadata: Option<Value>,
}

pub struct AgentServerOptions {
    pub data_dir: PathBuf,
    pub storage: StorageOptions,
    pub profiles: Vec<ProfileDefinition>,
    pub default_profile_id: Option<String>,
    pub providers: Vec<Value>,
    pub registered_tools: Vec<ToolDefinition>,
    pub tool_groups: BTreeMap<String, ToolGroupUpdate>,
    pub mcp_sources: Vec<McpToolSource>,
    /// Server-level registered skills (pure data, host paths stripped).
    /// Mutually exclusive with `skill_loader` (`400 invalid-server-config`).
    pub skills: Vec<SkillDefinition>,
    /// Optional unified in-memory [`SkillLoader`] bound 1-to-1 to this `AgentServer`.
    /// Mutually exclusive with `skills` (`400 invalid-server-config`).
    pub skill_loader: Option<Arc<SkillLoader>>,
    pub(super) skills_explicitly_set: bool,
    pub workspace_instructions: Option<String>,
    pub resolve_credential: Option<CredentialResolverFn>,
    /// Unified child spawn resolution hook.
    pub resolve_spawn: Option<ResolveSpawnFn>,
    pub protocol: Option<Arc<dyn Protocol>>,
    pub on_interaction: Option<InteractionCallbackFn>,
    /// Open policy governing persisted `(model, effort)` bindings invalidated by `update_surface`,
    /// cold restart, or `rewind` (default: [`BindingFallbackPolicy::Fallback`]).
    pub binding_fallback: BindingFallbackPolicy,
    /// Synchronous, runtime-only policy overriding built-in model error handling across all 5
    /// sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`). Excluded from
    /// `implementationHash` v7 and `update_surface` (default: [`ModelErrorPolicy::Default`]).
    pub model_error_policy: ModelErrorPolicy,
    /// Process-level default transport and backpressure settings for [`crate::WatchStream`]
    /// subscriptions (`session-service@1.2.0`; runtime-only, excluded from `implementationHash` v7).
    pub watch: WatchServerOptions,
}

impl AgentServerOptions {
    pub fn new(
        data_dir: impl Into<PathBuf>,
        profiles: Vec<ProfileDefinition>,
        providers: Vec<Value>,
    ) -> Self {
        Self {
            data_dir: data_dir.into(),
            storage: StorageOptions::default(),
            profiles,
            default_profile_id: None,
            providers,
            registered_tools: Vec::new(),
            tool_groups: BTreeMap::new(),
            mcp_sources: Vec::new(),
            skills: Vec::new(),
            skill_loader: None,
            skills_explicitly_set: false,
            workspace_instructions: None,
            resolve_credential: None,
            resolve_spawn: None,
            protocol: None,
            on_interaction: None,
            binding_fallback: BindingFallbackPolicy::Fallback,
            model_error_policy: ModelErrorPolicy::Default,
            watch: WatchServerOptions::default(),
        }
    }

    pub fn with_watch(mut self, watch: WatchServerOptions) -> Self {
        self.watch = watch;
        self
    }

    pub fn with_binding_fallback(mut self, policy: BindingFallbackPolicy) -> Self {
        self.binding_fallback = policy;
        self
    }

    pub fn with_model_error_policy(mut self, policy: ModelErrorPolicy) -> Self {
        self.model_error_policy = policy;
        self
    }

    pub fn with_skills(mut self, skills: Vec<SkillDefinition>) -> Self {
        self.skills = skills;
        self.skills_explicitly_set = true;
        self
    }

    pub fn with_skill_loader(mut self, skill_loader: Arc<SkillLoader>) -> Self {
        self.skill_loader = Some(skill_loader);
        self
    }

    pub fn with_resolve_spawn(mut self, resolve_spawn: ResolveSpawnFn) -> Self {
        self.resolve_spawn = Some(resolve_spawn);
        self
    }

    pub fn with_default_profile_id(mut self, id: impl Into<String>) -> Self {
        self.default_profile_id = Some(id.into());
        self
    }

    pub fn with_tool_groups(mut self, tool_groups: BTreeMap<String, ToolGroupUpdate>) -> Self {
        self.tool_groups = tool_groups;
        self
    }

    pub fn with_tool_group(
        mut self,
        group_id: impl Into<String>,
        update: ToolGroupUpdate,
    ) -> Self {
        self.tool_groups.insert(group_id.into(), update);
        self
    }

    pub fn with_workspace_instructions(mut self, instructions: impl Into<String>) -> Self {
        self.workspace_instructions = Some(instructions.into());
        self
    }

    pub fn with_storage(mut self, storage: StorageOptions) -> Self {
        self.storage = storage;
        self
    }

    pub fn with_lock_scope(mut self, lock_scope: StorageLockScope) -> Self {
        self.storage.lock_scope = lock_scope;
        self
    }

    pub fn with_lock_file(mut self, lock_file: impl Into<String>) -> Self {
        self.storage.lock_file = lock_file.into();
        self
    }

    pub fn with_layout(mut self, layout: StorageLayout) -> Self {
        self.storage.layout = layout;
        self
    }

    pub fn with_sessions_dir(mut self, sessions_dir: impl Into<String>) -> Self {
        self.storage.sessions_dir = sessions_dir.into();
        self
    }

    pub fn with_journal_file(mut self, journal_file: impl Into<String>) -> Self {
        self.storage.journal_file = journal_file.into();
        self
    }
}

#[derive(Clone, Debug, Default)]
pub struct CreateSessionOptions {
    pub profile_id: String,
    pub session_id: Option<String>,
    pub metadata: Option<Value>,
    pub initial_tasks: Option<Vec<Value>>,
    /// Optional initial Layer 3 pinned skill IDs (`None` -> `profile.knowledge.default_skills`; `Some(vec![])` clears all).
    pub skills: Option<Vec<String>>,
    /// Optional named preset key in `profile.instruction_presets` (persisted as `activeBinding.instructionPreset`).
    pub instruction_preset: Option<String>,
    /// Optional initial model key override (must be allowed by `profile.models.allowed ?? [default]`).
    pub model: Option<String>,
    /// Optional three-state initial reasoning effort override (`Unspecified` / `Clear` / `Set`).
    pub effort: EffortOverride,
    /// Optional three-state initial `maxOutputTokens` override (`Unspecified` / `Clear` / `Set`).
    pub max_output_tokens: MaxOutputTokensOverride,
}

impl CreateSessionOptions {
    pub fn new(profile_id: impl Into<String>) -> Self {
        Self {
            profile_id: profile_id.into(),
            ..Default::default()
        }
    }

    pub fn with_skills(mut self, skills: Vec<String>) -> Self {
        self.skills = Some(skills);
        self
    }

    pub fn with_instruction_preset(mut self, preset: impl Into<String>) -> Self {
        self.instruction_preset = Some(preset.into());
        self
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
}
