//! Global live model defaults snapshot (`AgentServer::model_defaults()`) and open,
//! unified `binding_fallback` policy resolution across all server/session/runtime entry points (Layer 3).
//!
//! Guarantees:
//! 1. Zero-side-effect O(1) generation-cached memory projection [`build_model_defaults_snapshot_from_parts`]
//!    exposing ZERO credentials, auth headers, or transport endpoints.
//! 2. Exact 3-tier [`resolve_fallback_effort`] rule (strictly scoped to built-in `binding_fallback`
//!    and `ProfileModelDefaults.fallback_effort` observation — NEVER alters initial conversation birth
//!    or explicit model-switch omitted-effort `None` semantics, and does NOT predict custom callback decisions).
//! 3. Single pure function [`resolve_binding_with_fallback`] shared by `update_surface`, `open_session`,
//!    `rebind`, `rewind`, `directive`, `configure`, `BoundaryCommit`, `drain_one_follow_up`, `sampling`,
//!    `sideband`/`probe`/`conversation_ask`, `context`/`context_budget`, `compact`, `recall_context`,
//!    and `resolve_conversation_tool_output_limit`.
//! 4. Panic-safe, fail-closed validation of `BindingFallbackPolicy::Custom` callbacks (`400 invalid-fallback-binding`,
//!    or `compatible = false` on read-only `Open` phase).

use std::collections::BTreeMap;
use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use serde_json::{Map, Value, json};

use crate::definitions::ProfileDefinition;
use crate::definitions::provider::{REASONING_EFFORTS, lookup_catalog_model};
use crate::errors::{Error, Result};
use crate::surface::snapshot::HostSurfaceSnapshot;

/// Read-only capability summary for one registered `provider/model` catalog entry.
/// Contains zero credentials, auth headers, or transport endpoints.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelCapabilitySummary {
    pub model: String,
    pub provider_id: String,
    pub protocol: String,
    pub context_tokens: u64,
    pub max_output_tokens: u64,
    pub reasoning_efforts: Vec<String>,
    pub input_modalities: Vec<String>,
}

impl ModelCapabilitySummary {
    pub fn to_json(&self) -> Value {
        json!({
            "model": self.model,
            "providerId": self.provider_id,
            "protocol": self.protocol,
            "contextTokens": self.context_tokens,
            "maxOutputTokens": self.max_output_tokens,
            "reasoningEfforts": self.reasoning_efforts,
            "inputModalities": self.input_modalities,
        })
    }
}

/// Read-only live default model & effort summary for one registered `Profile`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ProfileModelDefaults {
    pub profile_id: String,
    pub default_model: String,
    pub default_effort: Option<String>,
    /// Effort derived by the built-in fallback policy for `default_model` (3-tier rule).
    /// Does NOT predict custom `binding_fallback` callback decisions and does NOT alter initial
    /// conversation birth semantics when `default_effort` is unset.
    pub fallback_effort: Option<String>,
    pub default_max_output_tokens: Option<u64>,
    pub allowed_models: Vec<String>,
}

impl ProfileModelDefaults {
    pub fn to_json(&self) -> Value {
        json!({
            "profileId": self.profile_id,
            "defaultModel": self.default_model,
            "defaultEffort": self.default_effort,
            "fallbackEffort": self.fallback_effort,
            "defaultMaxOutputTokens": self.default_max_output_tokens,
            "allowedModels": self.allowed_models,
        })
    }
}

/// Zero-side-effect O(1) memory snapshot returned by [`crate::AgentServer::model_defaults`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ModelDefaultsSnapshot {
    pub generation: u64,
    pub default_profile_id: String,
    pub profiles: BTreeMap<String, ProfileModelDefaults>,
    pub models: BTreeMap<String, ModelCapabilitySummary>,
}

impl ModelDefaultsSnapshot {
    pub fn to_json(&self) -> Value {
        let mut profiles_map = Map::with_capacity(self.profiles.len());
        for (k, v) in &self.profiles {
            profiles_map.insert(k.clone(), v.to_json());
        }
        let mut models_map = Map::with_capacity(self.models.len());
        for (k, v) in &self.models {
            models_map.insert(k.clone(), v.to_json());
        }
        json!({
            "generation": self.generation,
            "defaultProfileId": self.default_profile_id,
            "profiles": Value::Object(profiles_map),
            "models": Value::Object(models_map),
        })
    }
}

/// Reason a persisted `(model, effort)` binding became invalid against the target `HostSurfaceSnapshot`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BindingFallbackReason {
    ModelUnavailable,
    EffortUnsupported,
}

impl BindingFallbackReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::ModelUnavailable => "model-unavailable",
            Self::EffortUnsupported => "effort-unsupported",
        }
    }
}

/// Lifecycle phase in which `binding_fallback` is being evaluated.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum BindingFallbackPhase {
    SurfaceUpdate,
    Open,
    Rebind,
    Rewind,
    Execution,
}

impl BindingFallbackPhase {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::SurfaceUpdate => "surface_update",
            Self::Open => "open",
            Self::Rebind => "rebind",
            Self::Rewind => "rewind",
            Self::Execution => "execution",
        }
    }
}

/// Read-only context passed to [`BindingFallbackPolicy::Custom`] callbacks.
///
/// During `BindingFallbackPhase::SurfaceUpdate`, `live_defaults` reflects the **candidate**
/// snapshot being validated (NOT the not-yet-swapped `server.model_defaults()`).
#[derive(Clone, Debug, PartialEq)]
pub struct BindingFallbackContext {
    pub reason: BindingFallbackReason,
    pub phase: BindingFallbackPhase,
    pub session_id: String,
    pub conversation_id: String,
    pub profile_id: String,
    pub current_binding: Value,
    pub live_defaults: Arc<ModelDefaultsSnapshot>,
}

impl BindingFallbackContext {
    pub fn current_model(&self) -> Option<&str> {
        self.current_binding
            .get("model")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
    }

    pub fn current_effort(&self) -> Option<&str> {
        binding_effective_effort(&self.current_binding)
    }

    pub fn current_max_output_tokens(&self) -> Option<u64> {
        self.current_binding
            .get("maxOutputTokens")
            .and_then(Value::as_u64)
    }
}

/// Decision returned by a [`BindingFallbackPolicy::Custom`] callback.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum BindingFallbackDecision {
    /// Fall back to a valid binding under the target `HostSurfaceSnapshot`.
    ///
    /// - `model: None` inherits built-in fallback (`current_model` for `EffortUnsupported`,
    ///   `profile.models.default` for `ModelUnavailable`).
    /// - `effort: None` inherits the 3-tier built-in `fallback_effort` for the chosen model;
    ///   `Some(None)` explicitly clears effort (`null`, omitted on wire);
    ///   `Some(Some(e))` binds an explicit effort tier `e`.
    /// - `max_output_tokens: None` clamps inherited `maxOutputTokens` to the chosen model limit;
    ///   `Some(None)` explicitly clears custom `maxOutputTokens`;
    ///   `Some(Some(n))` binds an explicit `maxOutputTokens = n`.
    Fallback {
        model: Option<String>,
        effort: Option<Option<String>>,
        max_output_tokens: Option<Option<u64>>,
    },
    /// Reject the stale binding (behaves identically to [`BindingFallbackPolicy::Strict`]).
    Reject,
}

impl BindingFallbackDecision {
    pub fn fallback() -> Self {
        Self::Fallback {
            model: None,
            effort: None,
            max_output_tokens: None,
        }
    }

    pub fn reject() -> Self {
        Self::Reject
    }

    pub fn with_model(mut self, model: impl Into<String>) -> Self {
        if let Self::Fallback { model: slot, .. } = &mut self {
            *slot = Some(model.into());
        }
        self
    }

    pub fn with_effort(mut self, effort: impl Into<String>) -> Self {
        if let Self::Fallback { effort: slot, .. } = &mut self {
            *slot = Some(Some(effort.into()));
        }
        self
    }

    pub fn clear_effort(mut self) -> Self {
        if let Self::Fallback { effort: slot, .. } = &mut self {
            *slot = Some(None);
        }
        self
    }

    pub fn with_max_output_tokens(mut self, max_output_tokens: u64) -> Self {
        if let Self::Fallback {
            max_output_tokens: slot,
            ..
        } = &mut self
        {
            *slot = Some(Some(max_output_tokens));
        }
        self
    }

    pub fn clear_max_output_tokens(mut self) -> Self {
        if let Self::Fallback {
            max_output_tokens: slot,
            ..
        } = &mut self
        {
            *slot = Some(None);
        }
        self
    }
}

/// Synchronous custom binding-fallback resolver callback (`Send + Sync`).
pub type BindingFallbackFn =
    Arc<dyn Fn(&BindingFallbackContext) -> BindingFallbackDecision + Send + Sync>;

/// Server-level policy governing persisted `(model, effort)` bindings invalidated by
/// `update_surface`, cold restart, or `rewind`.
#[derive(Clone, Default)]
pub enum BindingFallbackPolicy {
    /// Built-in automatic fallback (default): keeps current model on `EffortUnsupported`,
    /// falls back to `profile.models.default` on `ModelUnavailable`, resolves effort via the
    /// 3-tier `resolve_fallback_effort` rule, and clamps inherited `maxOutputTokens`.
    #[default]
    Fallback,
    /// Strict rejection: fails `update_surface` with `409 model-in-use` / `409 effort-in-use`,
    /// marks `open_session` `compatible = false`, fails `rebind` with `400`, and fails
    /// `rewind` / `execution` with `409 implementation-incompatible`.
    Strict,
    /// Open host callback invoked synchronously on each invalidated persisted binding.
    Custom(BindingFallbackFn),
}

impl BindingFallbackPolicy {
    pub fn custom<F>(f: F) -> Self
    where
        F: Fn(&BindingFallbackContext) -> BindingFallbackDecision + Send + Sync + 'static,
    {
        Self::Custom(Arc::new(f))
    }
}

impl fmt::Debug for BindingFallbackPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Fallback => write!(f, "BindingFallbackPolicy::Fallback"),
            Self::Strict => write!(f, "BindingFallbackPolicy::Strict"),
            Self::Custom(_) => write!(f, "BindingFallbackPolicy::Custom(<fn>)"),
        }
    }
}

/// Extract normalized `reasoningEfforts` from a catalog model entry (omitted -> `[]`).
pub(crate) fn entry_reasoning_efforts(entry: &Value) -> Vec<String> {
    entry
        .get("reasoningEfforts")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default()
}

/// Extract normalized `inputModalities` from a catalog model entry (omitted -> `["text"]`).
pub(crate) fn entry_input_modalities(entry: &Value) -> Vec<String> {
    let vals: Vec<String> = entry
        .get("inputModalities")
        .and_then(Value::as_array)
        .map(|arr| {
            arr.iter()
                .filter_map(|v| v.as_str().map(str::to_owned))
                .collect()
        })
        .unwrap_or_default();
    if vals.is_empty() {
        vec!["text".to_owned()]
    } else {
        vals
    }
}

/// Read effective non-empty `effort` string from an `activeBinding` JSON value.
pub(crate) fn binding_effective_effort(active_binding: &Value) -> Option<&str> {
    active_binding
        .get("effort")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
}

pub(crate) fn profile_allows_model(profile: &ProfileDefinition, model_key: &str) -> bool {
    match &profile.models.allowed {
        Some(list) => list.iter().any(|m| m == model_key),
        None => model_key == profile.models.default,
    }
}

/// Exact 3-tier built-in fallback effort rule for `(profile, supported_efforts)`:
/// 1. If `profile.models.default_effort` is configured AND in `supported_efforts` -> use it.
/// 2. Else if `supported_efforts.len() == 1` -> use that sole tier.
/// 3. Else (0 or >1 tiers without a valid configured default) -> `None` (omit `effort` on wire).
///
/// Strictly scoped to built-in `binding_fallback` and `ProfileModelDefaults.fallback_effort`
/// observation — NEVER used for initial conversation birth or explicit model-switch omitted-effort
/// semantics.
fn resolve_fallback_effort_from_supported(
    profile: &ProfileDefinition,
    supported: &[String],
) -> Option<String> {
    if let Some(ref def) = profile.models.default_effort
        && supported.iter().any(|s| s == def)
    {
        return Some(def.clone());
    }
    if supported.len() == 1 {
        return Some(supported[0].clone());
    }
    None
}

pub(crate) fn resolve_fallback_effort(
    profile: &ProfileDefinition,
    target_entry: &Value,
) -> Option<String> {
    let supported = entry_reasoning_efforts(target_entry);
    resolve_fallback_effort_from_supported(profile, &supported)
}

/// Build an immutable, zero-credential [`ModelDefaultsSnapshot`] once per [`HostSurfaceSnapshot`]
/// generation in O(N log N) without per-model provider cloning or linear catalog lookups (P2-5).
pub(crate) fn build_model_defaults_snapshot_from_parts(
    generation: u64,
    providers: &BTreeMap<String, Value>,
    profiles_map: &BTreeMap<String, ProfileDefinition>,
    explicit_default_profile_id: Option<&str>,
    first_profile_id: &str,
) -> ModelDefaultsSnapshot {
    let mut models: BTreeMap<String, ModelCapabilitySummary> = BTreeMap::new();
    for (prov_id, prov) in providers {
        let provider_type = prov
            .get("type")
            .and_then(Value::as_str)
            .unwrap_or("chat-completions");
        if let Some(arr) = prov["models"].as_array() {
            for entry in arr {
                let Some(mid) = entry["id"].as_str().filter(|s| !s.is_empty()) else {
                    continue;
                };
                let full_key = format!("{prov_id}/{mid}");
                let protocol = entry
                    .get("type")
                    .and_then(Value::as_str)
                    .unwrap_or(provider_type)
                    .to_owned();
                models.insert(
                    full_key.clone(),
                    ModelCapabilitySummary {
                        model: full_key,
                        provider_id: prov_id.clone(),
                        protocol,
                        context_tokens: entry["contextTokens"].as_u64().unwrap_or(0),
                        max_output_tokens: entry["maxOutputTokens"].as_u64().unwrap_or(0),
                        reasoning_efforts: entry_reasoning_efforts(entry),
                        input_modalities: entry_input_modalities(entry),
                    },
                );
            }
        }
    }

    let mut profiles: BTreeMap<String, ProfileModelDefaults> = BTreeMap::new();
    for (pid, prof) in profiles_map {
        let fallback_effort = models.get(&prof.models.default).and_then(|cap| {
            resolve_fallback_effort_from_supported(prof, &cap.reasoning_efforts)
        });
        let allowed_models = prof
            .models
            .allowed
            .clone()
            .unwrap_or_else(|| vec![prof.models.default.clone()]);
        profiles.insert(
            pid.clone(),
            ProfileModelDefaults {
                profile_id: pid.clone(),
                default_model: prof.models.default.clone(),
                default_effort: prof.models.default_effort.clone(),
                fallback_effort,
                default_max_output_tokens: prof.models.max_output_tokens,
                allowed_models,
            },
        );
    }

    let default_profile_id = explicit_default_profile_id
        .map(str::to_owned)
        .or_else(|| {
            if !first_profile_id.is_empty() && profiles_map.contains_key(first_profile_id) {
                Some(first_profile_id.to_owned())
            } else {
                profiles_map.keys().next().cloned()
            }
        })
        .unwrap_or_default();

    ModelDefaultsSnapshot {
        generation,
        default_profile_id,
        profiles,
        models,
    }
}

/// Output of [`resolve_binding_with_fallback`].
#[derive(Clone, Debug)]
pub(crate) struct ResolvedFallbackBinding {
    pub model: String,
    pub effort: Option<String>,
    /// Stored `activeBinding.maxOutputTokens` value (`None` if unset/cleared on `activeBinding`).
    pub stored_max_output_tokens: Option<u64>,
    /// Effective clamped `maxOutputTokens` for runtime/read consumers (always `1..=entry.maxOutputTokens`).
    pub effective_max_output_tokens: u64,
    /// `Some(reason)` iff fallback was triggered; `None` if persisted binding was already valid.
    pub fallback_reason: Option<BindingFallbackReason>,
    /// Updated `activeBinding` JSON object when fallback triggered; `None` when already valid.
    pub updated_active_binding: Option<Value>,
}

/// Quick validity predicate for `(model, effort)` in `binding` against `(surface, profile)`.
pub(crate) fn diagnose_binding_invalidation(
    surface: &HostSurfaceSnapshot,
    profile: &ProfileDefinition,
    binding: &Value,
) -> Option<BindingFallbackReason> {
    let model = binding
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(profile.models.default.as_str());
    if !profile_allows_model(profile, model) {
        return Some(BindingFallbackReason::ModelUnavailable);
    }
    let Ok((_, entry)) = lookup_catalog_model(&surface.providers, model) else {
        return Some(BindingFallbackReason::ModelUnavailable);
    };
    if let Some(eff) = binding_effective_effort(binding) {
        let supported = entry_reasoning_efforts(entry);
        if !REASONING_EFFORTS.contains(&eff) || !supported.iter().any(|s| s == eff) {
            return Some(BindingFallbackReason::EffortUnsupported);
        }
    }
    None
}

fn invalid_fallback_binding_error(
    session_id: &str,
    conversation_id: &str,
    profile_id: &str,
    reason: &str,
    extra: Option<Value>,
) -> Error {
    let mut details = json!({
        "sessionId": session_id,
        "conversationId": conversation_id,
        "profileId": profile_id,
        "reason": reason,
    });
    if let (Some(dst), Some(src)) = (details.as_object_mut(), extra.and_then(|v| v.as_object().cloned())) {
        for (k, v) in src {
            dst.insert(k, v);
        }
    }
    Error::new("invalid-fallback-binding", 400).with_details(details)
}

#[allow(clippy::too_many_arguments)]
fn reject_invalid_binding(
    surface: &HostSurfaceSnapshot,
    phase: BindingFallbackPhase,
    reason: BindingFallbackReason,
    session_id: &str,
    conversation_id: &str,
    profile: &ProfileDefinition,
    current_model: &str,
    current_effort: Option<&str>,
) -> Error {
    let in_catalog = lookup_catalog_model(&surface.providers, current_model);
    match (phase, reason) {
        (BindingFallbackPhase::SurfaceUpdate, BindingFallbackReason::ModelUnavailable) => {
            let mut details = json!({
                "sessionId": session_id,
                "conversationId": conversation_id,
                "profileId": profile.id,
                "model": current_model,
            });
            if in_catalog.is_ok() && !profile_allows_model(profile, current_model) {
                details["reason"] = json!("outside-profile-allowed-models");
            }
            Error::new("model-in-use", 409).with_details(details)
        }
        (BindingFallbackPhase::SurfaceUpdate, BindingFallbackReason::EffortUnsupported) => {
            let supported = in_catalog
                .ok()
                .map(|(_, e)| entry_reasoning_efforts(e))
                .unwrap_or_default();
            Error::new("effort-in-use", 409).with_details(json!({
                "sessionId": session_id,
                "conversationId": conversation_id,
                "profileId": profile.id,
                "model": current_model,
                "effort": current_effort.unwrap_or_default(),
                "supportedEfforts": supported,
            }))
        }
        (BindingFallbackPhase::Rebind, BindingFallbackReason::ModelUnavailable) => {
            let sub_reason = if in_catalog.is_ok() {
                "outside-profile-allowed-models"
            } else {
                "model-not-found"
            };
            Error::new("invalid-model", 400).with_details(json!({
                "invalidModels": [{
                    "conversationId": conversation_id,
                    "profileId": profile.id,
                    "model": current_model,
                    "reason": sub_reason,
                }],
            }))
        }
        (BindingFallbackPhase::Rebind, BindingFallbackReason::EffortUnsupported) => {
            let supported = in_catalog
                .ok()
                .map(|(_, e)| entry_reasoning_efforts(e))
                .unwrap_or_default();
            Error::new("effort-not-allowed", 400).with_details(json!({
                "conversationId": conversation_id,
                "profileId": profile.id,
                "model": current_model,
                "effort": current_effort.unwrap_or_default(),
                "supportedEfforts": supported,
            }))
        }
        (
            BindingFallbackPhase::Rewind | BindingFallbackPhase::Execution | BindingFallbackPhase::Open,
            BindingFallbackReason::ModelUnavailable,
        ) => {
            let sub_reason = if in_catalog.is_ok() {
                "outside-profile-allowed-models"
            } else {
                "model-not-found"
            };
            Error::new("implementation-incompatible", 409).with_details(json!({
                "invalidModels": [{
                    "conversationId": conversation_id,
                    "profileId": profile.id,
                    "model": current_model,
                    "reason": sub_reason,
                }],
            }))
        }
        (
            BindingFallbackPhase::Rewind | BindingFallbackPhase::Execution | BindingFallbackPhase::Open,
            BindingFallbackReason::EffortUnsupported,
        ) => {
            let supported = in_catalog
                .ok()
                .map(|(_, e)| entry_reasoning_efforts(e))
                .unwrap_or_default();
            Error::new("implementation-incompatible", 409).with_details(json!({
                "invalidEfforts": [{
                    "conversationId": conversation_id,
                    "profileId": profile.id,
                    "model": current_model,
                    "effort": current_effort.unwrap_or_default(),
                    "supportedEfforts": supported,
                }],
            }))
        }
    }
}

fn build_updated_active_binding(
    current_binding: &Value,
    target_model: &str,
    target_effort: Option<&str>,
    stored_max_output_tokens: Option<u64>,
) -> Value {
    let mut updated = if current_binding.is_object() {
        current_binding.clone()
    } else {
        json!({})
    };
    updated["model"] = json!(target_model);
    match target_effort {
        Some(eff) => {
            updated["effort"] = json!(eff);
        }
        None => {
            if current_binding.get("effort").is_some() {
                updated["effort"] = Value::Null;
            }
        }
    }
    match stored_max_output_tokens {
        Some(m) => {
            updated["maxOutputTokens"] = json!(m);
        }
        None => {
            if let Some(obj) = updated.as_object_mut() {
                obj.remove("maxOutputTokens");
            }
        }
    }
    updated
}

/// Single pure resolver shared across all server, session, and runtime entry points.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_binding_with_fallback(
    surface: &HostSurfaceSnapshot,
    policy: &BindingFallbackPolicy,
    phase: BindingFallbackPhase,
    session_id: &str,
    conversation_id: &str,
    profile: &ProfileDefinition,
    current_binding: &Value,
) -> Result<ResolvedFallbackBinding> {
    let current_model = current_binding
        .get("model")
        .and_then(Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or(profile.models.default.as_str());
    let current_effort = binding_effective_effort(current_binding);
    let current_max_out = current_binding
        .get("maxOutputTokens")
        .and_then(Value::as_u64);

    let Some(reason) = diagnose_binding_invalidation(surface, profile, current_binding) else {
        let (_, entry) = lookup_catalog_model(&surface.providers, current_model)?;
        let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096).max(1);
        let effective_max = current_max_out
            .map(|m| m.min(entry_max).max(1))
            .or_else(|| profile.models.max_output_tokens.map(|p| p.min(entry_max).max(1)))
            .unwrap_or(entry_max);
        return Ok(ResolvedFallbackBinding {
            model: current_model.to_owned(),
            effort: current_effort.map(str::to_owned),
            stored_max_output_tokens: current_max_out,
            effective_max_output_tokens: effective_max,
            fallback_reason: None,
            updated_active_binding: None,
        });
    };

    let builtin_model = match reason {
        BindingFallbackReason::ModelUnavailable => profile.models.default.as_str(),
        BindingFallbackReason::EffortUnsupported => current_model,
    };
    let Ok((_, builtin_entry)) = lookup_catalog_model(&surface.providers, builtin_model) else {
        return Err(reject_invalid_binding(
            surface,
            phase,
            reason,
            session_id,
            conversation_id,
            profile,
            current_model,
            current_effort,
        ));
    };

    match policy {
        BindingFallbackPolicy::Strict => Err(reject_invalid_binding(
            surface,
            phase,
            reason,
            session_id,
            conversation_id,
            profile,
            current_model,
            current_effort,
        )),
        BindingFallbackPolicy::Fallback => {
            let target_effort = resolve_fallback_effort(profile, builtin_entry);
            let entry_max = builtin_entry["maxOutputTokens"].as_u64().unwrap_or(4096).max(1);
            let stored_max = current_max_out.map(|m| m.min(entry_max).max(1));
            let effective_max = stored_max
                .or_else(|| profile.models.max_output_tokens.map(|p| p.min(entry_max).max(1)))
                .unwrap_or(entry_max);
            let updated = build_updated_active_binding(
                current_binding,
                builtin_model,
                target_effort.as_deref(),
                stored_max,
            );
            Ok(ResolvedFallbackBinding {
                model: builtin_model.to_owned(),
                effort: target_effort,
                stored_max_output_tokens: stored_max,
                effective_max_output_tokens: effective_max,
                fallback_reason: Some(reason),
                updated_active_binding: Some(updated),
            })
        }
        BindingFallbackPolicy::Custom(resolver) => {
            let ctx = BindingFallbackContext {
                reason,
                phase,
                session_id: session_id.to_owned(),
                conversation_id: conversation_id.to_owned(),
                profile_id: profile.id.clone(),
                current_binding: current_binding.clone(),
                live_defaults: Arc::clone(&surface.cached_model_defaults),
            };
            let decision = match catch_unwind(AssertUnwindSafe(|| resolver(&ctx))) {
                Ok(dec) => dec,
                Err(_) => {
                    return Err(invalid_fallback_binding_error(
                        session_id,
                        conversation_id,
                        &profile.id,
                        "callback-panicked",
                        None,
                    ));
                }
            };
            match decision {
                BindingFallbackDecision::Reject => Err(reject_invalid_binding(
                    surface,
                    phase,
                    reason,
                    session_id,
                    conversation_id,
                    profile,
                    current_model,
                    current_effort,
                )),
                BindingFallbackDecision::Fallback {
                    model,
                    effort,
                    max_output_tokens,
                } => {
                    let chosen_model = match model {
                        Some(m) => {
                            if m.is_empty() {
                                return Err(invalid_fallback_binding_error(
                                    session_id,
                                    conversation_id,
                                    &profile.id,
                                    "invalid-model",
                                    Some(json!({"model": m})),
                                ));
                            }
                            m
                        }
                        None => builtin_model.to_owned(),
                    };
                    if !profile_allows_model(profile, &chosen_model) {
                        return Err(invalid_fallback_binding_error(
                            session_id,
                            conversation_id,
                            &profile.id,
                            "model-not-allowed",
                            Some(json!({"model": chosen_model})),
                        ));
                    }
                    let Ok((_, chosen_entry)) =
                        lookup_catalog_model(&surface.providers, &chosen_model)
                    else {
                        return Err(invalid_fallback_binding_error(
                            session_id,
                            conversation_id,
                            &profile.id,
                            "model-not-found",
                            Some(json!({"model": chosen_model})),
                        ));
                    };

                    let supported_efforts = entry_reasoning_efforts(chosen_entry);
                    let chosen_effort = match effort {
                        None => resolve_fallback_effort(profile, chosen_entry),
                        Some(None) => None,
                        Some(Some(eff)) => {
                            if !REASONING_EFFORTS.contains(&eff.as_str())
                                || !supported_efforts.iter().any(|s| s == &eff)
                            {
                                return Err(invalid_fallback_binding_error(
                                    session_id,
                                    conversation_id,
                                    &profile.id,
                                    "effort-not-allowed",
                                    Some(json!({
                                        "model": chosen_model,
                                        "effort": eff,
                                        "supportedEfforts": supported_efforts,
                                    })),
                                ));
                            }
                            Some(eff)
                        }
                    };

                    let entry_max = chosen_entry["maxOutputTokens"].as_u64().unwrap_or(4096).max(1);
                    let stored_max = match max_output_tokens {
                        None => current_max_out.map(|m| m.min(entry_max).max(1)),
                        Some(None) => None,
                        Some(Some(m)) => {
                            if m == 0 || m > entry_max {
                                return Err(invalid_fallback_binding_error(
                                    session_id,
                                    conversation_id,
                                    &profile.id,
                                    "invalid-max-output-tokens",
                                    Some(json!({
                                        "model": chosen_model,
                                        "maxOutputTokens": m,
                                        "limit": entry_max,
                                    })),
                                ));
                            }
                            Some(m)
                        }
                    };
                    let effective_max = stored_max
                        .or_else(|| {
                            profile
                                .models
                                .max_output_tokens
                                .map(|p| p.min(entry_max).max(1))
                        })
                        .unwrap_or(entry_max);
                    let updated = build_updated_active_binding(
                        current_binding,
                        &chosen_model,
                        chosen_effort.as_deref(),
                        stored_max,
                    );
                    Ok(ResolvedFallbackBinding {
                        model: chosen_model,
                        effort: chosen_effort,
                        stored_max_output_tokens: stored_max,
                        effective_max_output_tokens: effective_max,
                        fallback_reason: Some(reason),
                        updated_active_binding: Some(updated),
                    })
                }
            }
        }
    }
}

/// Pure Layer-3 binding delta projector for queued `PendingDirective` integrity & `update_surface`
/// checks (projects `model`, `effort`, `maxOutputTokens` without depending upward on Layer 4).
pub(crate) fn project_binding_delta_l3(
    binding: &Value,
    behaviors: &[Value],
    profile: &ProfileDefinition,
    providers: &BTreeMap<String, Value>,
) -> Value {
    let prev_model = binding["model"]
        .as_str()
        .filter(|s| !s.is_empty())
        .unwrap_or(profile.models.default.as_str());
    let mut next_b = binding.clone();
    let mut explicit_model: Option<String> = None;
    let mut explicit_effort = false;
    let mut explicit_max_out = false;
    let mut clear_max_out = false;

    for b in behaviors {
        match b["type"].as_str() {
            Some("model") => {
                next_b["model"] = b["model"].clone();
                if let Some(m) = b["model"].as_str() {
                    explicit_model = Some(m.to_owned());
                }
            }
            Some("effort") => {
                next_b["effort"] = b["effort"].clone();
                explicit_effort = true;
            }
            Some("maxOutputTokens") => {
                if b["maxOutputTokens"].is_null() {
                    clear_max_out = true;
                } else {
                    clear_max_out = false;
                    next_b["maxOutputTokens"] = b["maxOutputTokens"].clone();
                }
                explicit_max_out = true;
            }
            _ => {}
        }
    }

    if let Some(ref new_model) = explicit_model
        && new_model.as_str() != prev_model
        && let Ok((_, entry)) = lookup_catalog_model(providers, new_model)
    {
        if !explicit_effort
            && let Some(eff) = binding_effective_effort(&next_b)
        {
            let supported = entry_reasoning_efforts(entry);
            if !supported.iter().any(|s| s == eff) {
                next_b["effort"] = Value::Null;
            }
        }
        if !explicit_max_out {
            let entry_max = entry["maxOutputTokens"].as_u64().unwrap_or(4096);
            if let Some(m) = next_b["maxOutputTokens"].as_u64()
                && m > entry_max
            {
                next_b["maxOutputTokens"] = json!(entry_max);
            }
        }
    }

    if clear_max_out {
        let target_model = next_b["model"]
            .as_str()
            .filter(|s| !s.is_empty())
            .unwrap_or(profile.models.default.as_str());
        let entry_max = lookup_catalog_model(providers, target_model)
            .ok()
            .and_then(|(_, e)| e["maxOutputTokens"].as_u64());
        if let Some(pm) = profile.models.max_output_tokens {
            let clamped = entry_max.map_or(pm, |em| pm.min(em));
            next_b["maxOutputTokens"] = json!(clamped);
        } else if let Some(obj) = next_b.as_object_mut() {
            obj.remove("maxOutputTokens");
        }
    }

    next_b
}

/// Resolve a persisted `base_binding` before applying explicit caller `behaviors` (in `directive`
/// or `configure`): ONLY falls back stale inherited fields that are NOT explicitly overridden by
/// `explicit_behaviors`, leaving any explicit bad caller arguments to fail strictly with `400`.
#[allow(clippy::too_many_arguments)]
pub(crate) fn resolve_baseline_before_explicit_behaviors(
    surface: &HostSurfaceSnapshot,
    policy: &BindingFallbackPolicy,
    phase: BindingFallbackPhase,
    session_id: &str,
    conversation_id: &str,
    profile: &ProfileDefinition,
    base_binding: &Value,
    explicit_behaviors: &[Value],
) -> Result<(Value, Option<BindingFallbackReason>)> {
    let has_explicit_model = explicit_behaviors
        .iter()
        .any(|b| b["type"].as_str() == Some("model"));
    let has_explicit_effort = explicit_behaviors
        .iter()
        .any(|b| b["type"].as_str() == Some("effort"));

    let diag = diagnose_binding_invalidation(surface, profile, base_binding);
    let needs_baseline_fallback = match diag {
        None => false,
        Some(BindingFallbackReason::ModelUnavailable) => !has_explicit_model,
        Some(BindingFallbackReason::EffortUnsupported) => {
            !has_explicit_model && !has_explicit_effort
        }
    };
    if !needs_baseline_fallback {
        return Ok((base_binding.clone(), None));
    }
    let resolved = resolve_binding_with_fallback(
        surface,
        policy,
        phase,
        session_id,
        conversation_id,
        profile,
        base_binding,
    )?;
    Ok((
        resolved
            .updated_active_binding
            .unwrap_or_else(|| base_binding.clone()),
        resolved.fallback_reason,
    ))
}
