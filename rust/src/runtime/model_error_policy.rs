//! Unified, synchronous, runtime-only model error policy (`AgentServerOptions::model_error_policy`).
//!
//! Governs all 5 sampling purposes (`turn`, `sideband`, `probe`, `compaction`, `recall`) with
//! zero-cost strong enums (`Copy`, `const fn`, `Duration`), borrowed read-only context
//! (`&ModelErrorContext`) preserving unstripped `details` + orthogonal [`UpstreamRawError`],
//! `std::panic::catch_unwind` fail-closed isolation (`400 invalid-model-error-policy`),
//! and non-bypassable SDK safety ceilings (`max_attempts`, `retry_on_mid_stream`,
//! `max_turn_model_calls`, `turn_duration_ms`, and 4-part `compact_and_retry` guard).

use std::fmt;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::Duration;

use serde_json::{Value, json};

use crate::definitions::ResolvedModelRetry;
use crate::errors::{Error, UpstreamRawError};
use crate::llm::attempt::{compute_retry_delay_ms, is_retryable_model_error};

/// Closed 5-variant sampling purpose delivered to [`ModelErrorPolicy`] callbacks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ModelErrorPurpose {
    Turn,
    Sideband,
    Probe,
    Compaction,
    Recall,
}

impl ModelErrorPurpose {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Turn => "turn",
            Self::Sideband => "sideband",
            Self::Probe => "probe",
            Self::Compaction => "compaction",
            Self::Recall => "recall",
        }
    }

    pub(crate) fn from_str_lossy(raw: &str) -> Self {
        match raw {
            "turn" => Self::Turn,
            "sideband" => Self::Sideband,
            "probe" => Self::Probe,
            "compaction" => Self::Compaction,
            "recall" => Self::Recall,
            _ => Self::Sideband,
        }
    }
}

/// Closed 3-variant effective wire protocol delivered to [`ModelErrorPolicy`] callbacks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum ModelProtocol {
    ChatCompletions,
    OpenaiResponses,
    AnthropicMessages,
}

impl ModelProtocol {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ChatCompletions => "chat-completions",
            Self::OpenaiResponses => "openai-responses",
            Self::AnthropicMessages => "anthropic-messages",
        }
    }

    pub(crate) fn from_provider_type(raw: Option<&str>) -> Self {
        match raw {
            Some("openai-responses") => Self::OpenaiResponses,
            Some("anthropic-messages") => Self::AnthropicMessages,
            _ => Self::ChatCompletions,
        }
    }
}

/// Pre-computed built-in SDK decision delivered on [`ModelErrorContext::default_decision`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum DefaultModelErrorDecision {
    Retry { delay_ms: u64 },
    CompactAndRetry,
    Fail,
}

/// Closed decision returned by a [`ModelErrorPolicy`] callback.
///
/// Illegal actions and negative delays are unrepresentable at compile time.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum ModelErrorDecision {
    /// Adopt [`ModelErrorContext::default_decision`] without re-rolling backoff jitter.
    #[default]
    Default,
    /// Retry the same frozen request (`delay_ms: None` reuses default retry delay or computes
    /// standard exponential backoff; `Some(ms)` is clamped to `retry_policy.max_delay_ms`).
    Retry { delay_ms: Option<u64> },
    /// Run a single `BlockingCompact` and rebuild the frozen request (turn-only, 1x per step).
    CompactAndRetry,
    /// Stop retrying immediately and surface the original `ModelError`.
    Fail,
}

impl ModelErrorDecision {
    pub const fn use_default() -> Self {
        Self::Default
    }

    pub const fn retry() -> Self {
        Self::Retry { delay_ms: None }
    }

    pub const fn retry_after_ms(delay_ms: u64) -> Self {
        Self::Retry {
            delay_ms: Some(delay_ms),
        }
    }

    pub fn retry_after(delay: Duration) -> Self {
        let ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        Self::Retry { delay_ms: Some(ms) }
    }

    pub const fn compact_and_retry() -> Self {
        Self::CompactAndRetry
    }

    pub const fn fail() -> Self {
        Self::Fail
    }
}

/// Owned, isolated error snapshot delivered on [`ModelErrorContext::error`].
///
/// Unlike persisted journal diagnostics, `details` is an **unstripped** clone of [`Error::details`]
/// (preserving custom `Protocol` fields alongside wire diagnostics) and `raw` carries the bounded
/// [`UpstreamRawError`] passthrough verbatim.
#[derive(Clone, Debug, PartialEq)]
pub struct ModelErrorSnapshot {
    pub code: String,
    pub message: String,
    pub retryable: bool,
    pub retry_after_ms: u64,
    pub details: Option<Value>,
    pub raw: Option<UpstreamRawError>,
}

impl ModelErrorSnapshot {
    pub(crate) fn from_error(err: &Error) -> Self {
        Self {
            code: err.code.clone(),
            message: err.to_string(),
            retryable: is_retryable_model_error(err),
            retry_after_ms: err.retry_after_ms,
            details: err.details.clone(),
            raw: err.raw.clone(),
        }
    }

    /// Borrowed `details.upstream.type`, if present and a string.
    pub fn upstream_type(&self) -> Option<&str> {
        self.details
            .as_ref()?
            .pointer("/upstream/type")
            .and_then(Value::as_str)
    }

    /// Borrowed `details.upstream.code`, if present and a string.
    pub fn upstream_code(&self) -> Option<&str> {
        self.details
            .as_ref()?
            .pointer("/upstream/code")
            .and_then(Value::as_str)
    }

    /// Borrowed `details.upstream.message`, if present and a string.
    pub fn upstream_message(&self) -> Option<&str> {
        self.details
            .as_ref()?
            .pointer("/upstream/message")
            .and_then(Value::as_str)
    }

    /// Observed upstream HTTP status code (`details.status` -> `details.transport.status` -> `raw.http_status`).
    pub fn http_status(&self) -> Option<u16> {
        self.details
            .as_ref()
            .and_then(|d| d.get("status"))
            .and_then(Value::as_u64)
            .and_then(|n| u16::try_from(n).ok())
            .or_else(|| {
                self.details
                    .as_ref()
                    .and_then(|d| d.pointer("/transport/status"))
                    .and_then(Value::as_u64)
                    .and_then(|n| u16::try_from(n).ok())
            })
            .or_else(|| self.raw.as_ref().and_then(|r| r.http_status))
    }

    /// Borrowed `details.transport.source`, if present and a string.
    pub fn transport_source(&self) -> Option<&str> {
        self.details
            .as_ref()?
            .pointer("/transport/source")
            .and_then(Value::as_str)
    }

    /// Borrowed `details.reason` for `invalid-stream` failures, if present and a string.
    pub fn invalid_stream_reason(&self) -> Option<&str> {
        self.details
            .as_ref()?
            .get("reason")
            .and_then(Value::as_str)
    }
}

/// Read-only, credential-free context passed by immutable borrow to [`ModelErrorPolicyFn`].
#[derive(Clone, Debug, PartialEq)]
pub struct ModelErrorContext {
    pub session_id: String,
    pub conversation_id: String,
    pub turn_id: Option<String>,
    pub profile_id: String,
    pub purpose: ModelErrorPurpose,
    pub request_ref: String,
    pub model: String,
    pub provider_id: String,
    pub protocol: ModelProtocol,
    pub attempt_number: u32,
    pub max_attempts: u32,
    pub had_delta: bool,
    pub retry_on_mid_stream: bool,
    pub overflow_compacted: bool,
    pub compaction_available: bool,
    pub error: ModelErrorSnapshot,
    pub default_decision: DefaultModelErrorDecision,
}

/// Synchronous, thread-safe callback deciding how to handle a failed model sampling attempt.
pub type ModelErrorPolicyFn = Arc<dyn Fn(&ModelErrorContext) -> ModelErrorDecision + Send + Sync>;

/// Server-level model error handling policy (`AgentServerOptions::model_error_policy`).
///
/// Purely runtime-only: excluded from `session:meta`, `implementationHash` v7, and `update_surface`.
#[derive(Clone, Default)]
pub enum ModelErrorPolicy {
    /// Built-in default rules with zero callback allocation overhead.
    #[default]
    Default,
    /// Custom synchronous policy callback invoked outside all internal locks.
    Custom(ModelErrorPolicyFn),
}

impl ModelErrorPolicy {
    pub fn custom<F>(f: F) -> Self
    where
        F: Fn(&ModelErrorContext) -> ModelErrorDecision + Send + Sync + 'static,
    {
        Self::Custom(Arc::new(f))
    }
}

impl fmt::Debug for ModelErrorPolicy {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Default => f.write_str("ModelErrorPolicy::Default"),
            Self::Custom(_) => f.write_str("ModelErrorPolicy::Custom(<fn>)"),
        }
    }
}

/// Effective action produced after applying [`ModelErrorPolicy`] and enforcing all hard SDK ceilings.
#[derive(Debug)]
pub(crate) enum EffectiveModelErrorAction {
    Retry { delay_ms: u64 },
    CompactAndRetry,
    Fail,
    TurnDurationExceeded,
    PolicyError(Error),
}

pub(crate) struct ModelErrorEvalInput<'a> {
    pub policy: &'a ModelErrorPolicy,
    pub session_id: &'a str,
    pub conversation_id: &'a str,
    pub turn_id: Option<&'a str>,
    pub profile_id: &'a str,
    pub purpose: ModelErrorPurpose,
    pub request_ref: &'a str,
    pub model: &'a str,
    pub provider_id: &'a str,
    pub protocol: ModelProtocol,
    pub attempt_number: u64,
    pub retry_policy: &'a ResolvedModelRetry,
    pub had_delta: bool,
    pub overflow_compacted: bool,
    pub compaction_configured: bool,
    pub has_model_call_budget: bool,
    pub error: &'a Error,
}

pub(crate) fn provider_id_from_model_key<'a>(
    model_key: &'a str,
    fallback_provider_id: &'a str,
) -> &'a str {
    model_key
        .split_once('/')
        .map(|(provider_id, _)| provider_id)
        .filter(|provider_id| !provider_id.is_empty())
        .unwrap_or(fallback_provider_id)
}

/// Evaluate [`ModelErrorPolicy`] strictly outside internal locks, enforcing every hard safety ceiling
/// and isolating any callback panic into `400 invalid-model-error-policy { reason: "callback-threw" }`.
pub(crate) fn evaluate_model_error_policy(
    input: ModelErrorEvalInput<'_>,
    get_remaining_turn_duration: impl Fn() -> Option<Duration>,
) -> EffectiveModelErrorAction {
    // Non-model service errors (e.g. credential failure, unsupported modality) never invoke policy.
    if !input.error.is_model_error {
        return EffectiveModelErrorAction::Fail;
    }

    let is_turn = input.purpose == ModelErrorPurpose::Turn;
    let had_delta = is_turn && input.had_delta;
    let overflow_compacted = is_turn && input.overflow_compacted;
    let compaction_available = is_turn && !overflow_compacted && input.compaction_configured;
    let retry_structurally_allowed = input.attempt_number
        < u64::from(input.retry_policy.max_attempts)
        && (!had_delta || input.retry_policy.retry_on_mid_stream)
        && (!is_turn || input.has_model_call_budget);

    // Preemption guard: if turnDurationMs already expired before evaluating policy, fail immediately
    // with `turn-duration-exceeded` without invoking any custom callback.
    let rem_initial = if is_turn {
        get_remaining_turn_duration()
    } else {
        None
    };
    if rem_initial.is_some_and(|d| d.is_zero()) {
        return EffectiveModelErrorAction::TurnDurationExceeded;
    }

    // 1. Pre-compute built-in default decision.
    let default_decision = if is_turn
        && input.error.code == "context-overflow"
        && compaction_available
        && input.has_model_call_budget
    {
        DefaultModelErrorDecision::CompactAndRetry
    } else if is_retryable_model_error(input.error) && retry_structurally_allowed {
        let delay_ms = compute_retry_delay_ms(
            input.retry_policy,
            input.attempt_number,
            input.error.retry_after_ms,
        );
        if is_turn && rem_initial.is_some_and(|rem| rem <= Duration::from_millis(delay_ms)) {
            DefaultModelErrorDecision::Fail
        } else {
            DefaultModelErrorDecision::Retry { delay_ms }
        }
    } else {
        DefaultModelErrorDecision::Fail
    };

    // 2. Fast-path: Default policy performs zero context allocation or cloning.
    let ModelErrorPolicy::Custom(cb) = input.policy else {
        return match default_decision {
            DefaultModelErrorDecision::Retry { delay_ms } => {
                EffectiveModelErrorAction::Retry { delay_ms }
            }
            DefaultModelErrorDecision::CompactAndRetry => {
                EffectiveModelErrorAction::CompactAndRetry
            }
            DefaultModelErrorDecision::Fail => EffectiveModelErrorAction::Fail,
        };
    };

    // 3. Build owned, isolated read-only context and invoke callback with panic isolation.
    let ctx = ModelErrorContext {
        session_id: input.session_id.to_owned(),
        conversation_id: input.conversation_id.to_owned(),
        turn_id: if is_turn {
            input.turn_id.filter(|s| !s.is_empty()).map(str::to_owned)
        } else {
            None
        },
        profile_id: input.profile_id.to_owned(),
        purpose: input.purpose,
        request_ref: input.request_ref.to_owned(),
        model: input.model.to_owned(),
        provider_id: input.provider_id.to_owned(),
        protocol: input.protocol,
        attempt_number: u32::try_from(input.attempt_number).unwrap_or(u32::MAX),
        max_attempts: input.retry_policy.max_attempts,
        had_delta,
        retry_on_mid_stream: input.retry_policy.retry_on_mid_stream,
        overflow_compacted,
        compaction_available,
        error: ModelErrorSnapshot::from_error(input.error),
        default_decision,
    };

    let decision = match catch_unwind(AssertUnwindSafe(|| cb(&ctx))) {
        Ok(decision) => decision,
        Err(_) => {
            return EffectiveModelErrorAction::PolicyError(
                Error::new("invalid-model-error-policy", 400)
                    .with_details(json!({"reason": "callback-threw"})),
            );
        }
    };

    // 4. Enforce non-bypassable hard SDK ceilings against the returned decision.
    let check_turn_deadline = || -> Option<Duration> {
        if is_turn {
            get_remaining_turn_duration()
        } else {
            None
        }
    };

    match decision {
        ModelErrorDecision::Default => match default_decision {
            DefaultModelErrorDecision::Fail => EffectiveModelErrorAction::Fail,
            DefaultModelErrorDecision::CompactAndRetry => {
                if check_turn_deadline().is_some_and(|d| d.is_zero()) {
                    EffectiveModelErrorAction::TurnDurationExceeded
                } else {
                    EffectiveModelErrorAction::CompactAndRetry
                }
            }
            DefaultModelErrorDecision::Retry { delay_ms } => {
                if let Some(rem) = check_turn_deadline() {
                    if rem.is_zero() {
                        return EffectiveModelErrorAction::TurnDurationExceeded;
                    }
                    if rem <= Duration::from_millis(delay_ms) {
                        return EffectiveModelErrorAction::Fail;
                    }
                }
                EffectiveModelErrorAction::Retry { delay_ms }
            }
        },
        ModelErrorDecision::Fail => EffectiveModelErrorAction::Fail,
        ModelErrorDecision::Retry {
            delay_ms: custom_delay,
        } => {
            if !retry_structurally_allowed {
                return EffectiveModelErrorAction::Fail;
            }
            let effective_delay_ms = match custom_delay {
                Some(ms) => ms.min(input.retry_policy.max_delay_ms),
                None => match default_decision {
                    DefaultModelErrorDecision::Retry { delay_ms } => delay_ms,
                    _ => compute_retry_delay_ms(
                        input.retry_policy,
                        input.attempt_number,
                        input.error.retry_after_ms,
                    ),
                },
            };
            if let Some(rem) = check_turn_deadline() {
                if rem.is_zero() {
                    return EffectiveModelErrorAction::TurnDurationExceeded;
                }
                if rem <= Duration::from_millis(effective_delay_ms) {
                    return EffectiveModelErrorAction::Fail;
                }
            }
            EffectiveModelErrorAction::Retry {
                delay_ms: effective_delay_ms,
            }
        }
        ModelErrorDecision::CompactAndRetry => {
            if !compaction_available || !input.has_model_call_budget {
                return EffectiveModelErrorAction::Fail;
            }
            if check_turn_deadline().is_some_and(|d| d.is_zero()) {
                return EffectiveModelErrorAction::TurnDurationExceeded;
            }
            EffectiveModelErrorAction::CompactAndRetry
        }
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    fn retry_cfg(max_attempts: u32, max_delay_ms: u64, retry_on_mid_stream: bool) -> ResolvedModelRetry {
        ResolvedModelRetry {
            max_attempts,
            initial_delay_ms: 100,
            max_delay_ms,
            retry_on_mid_stream,
        }
    }

    fn base_input<'a>(
        policy: &'a ModelErrorPolicy,
        retry_policy: &'a ResolvedModelRetry,
        error: &'a Error,
    ) -> ModelErrorEvalInput<'a> {
        ModelErrorEvalInput {
            policy,
            session_id: "sess_1",
            conversation_id: "main",
            turn_id: Some("turn_1"),
            profile_id: "worker",
            purpose: ModelErrorPurpose::Turn,
            request_ref: "req_1",
            model: "prov/fast",
            provider_id: "prov",
            protocol: ModelProtocol::ChatCompletions,
            attempt_number: 1,
            retry_policy,
            had_delta: false,
            overflow_compacted: false,
            compaction_configured: true,
            has_model_call_budget: true,
            error,
        }
    }

    #[test]
    fn snapshot_accessors_preserve_unstripped_details_and_raw_status_fallback() {
        let err = Error::model("model-error", true)
            .with_retry_after_ms(1250)
            .with_details(json!({
                "upstream": {
                    "type": "gateway_reset",
                    "code": "gw_502",
                    "message": "transient reset"
                },
                "customVendorField": {"region": "us-east-1"}
            }))
            .with_raw(UpstreamRawError {
                http_status: Some(502),
                request_id: Some("req_abc".to_owned()),
                body: Some("<html>502</html>".to_owned()),
                ..Default::default()
            });
        let snap = ModelErrorSnapshot::from_error(&err);
        assert_eq!(snap.code, "model-error");
        assert_eq!(snap.message, "model-error");
        // Built-in 4-code predicate overrides erroneous `retryable: true` on `model-error`!
        assert!(!snap.retryable);
        assert_eq!(snap.retry_after_ms, 1250);
        assert_eq!(snap.upstream_type(), Some("gateway_reset"));
        assert_eq!(snap.upstream_code(), Some("gw_502"));
        assert_eq!(snap.upstream_message(), Some("transient reset"));
        assert_eq!(snap.http_status(), Some(502));
        assert_eq!(snap.transport_source(), None);
        assert_eq!(snap.invalid_stream_reason(), None);
        assert_eq!(
            snap.details.as_ref().unwrap()["customVendorField"]["region"],
            "us-east-1"
        );
        assert_eq!(snap.raw.as_ref().unwrap().request_id.as_deref(), Some("req_abc"));

        // `details.status` > `details.transport.status` > `raw.http_status`
        let transport_err = Error::model("transport", true)
            .with_details(json!({
                "transport": {"source": "http-response-5xx", "status": 503, "elapsedMs": 12}
            }))
            .with_raw(UpstreamRawError {
                http_status: Some(500),
                ..Default::default()
            });
        let tsnap = ModelErrorSnapshot::from_error(&transport_err);
        assert!(tsnap.retryable);
        assert_eq!(tsnap.http_status(), Some(503));
        assert_eq!(tsnap.transport_source(), Some("http-response-5xx"));

        let inv_err = Error::model("invalid-stream", false)
            .with_details(json!({"reason": "malformed-json"}));
        assert_eq!(
            ModelErrorSnapshot::from_error(&inv_err).invalid_stream_reason(),
            Some("malformed-json")
        );
    }

    #[test]
    fn decision_constructors_and_default_jitter_reuse_and_clamping() {
        assert_eq!(ModelErrorDecision::use_default(), ModelErrorDecision::Default);
        assert_eq!(ModelErrorDecision::retry(), ModelErrorDecision::Retry { delay_ms: None });
        assert_eq!(
            ModelErrorDecision::retry_after_ms(42),
            ModelErrorDecision::Retry { delay_ms: Some(42) }
        );
        assert_eq!(
            ModelErrorDecision::retry_after(Duration::from_millis(250)),
            ModelErrorDecision::Retry { delay_ms: Some(250) }
        );
        assert_eq!(
            ModelErrorDecision::compact_and_retry(),
            ModelErrorDecision::CompactAndRetry
        );
        assert_eq!(ModelErrorDecision::fail(), ModelErrorDecision::Fail);

        // Returning Default reuses the exact precomputed default_decision delay without re-rolling!
        let seen_default = Arc::new(AtomicUsize::new(0));
        let seen_clone = Arc::clone(&seen_default);
        let policy = ModelErrorPolicy::custom(move |ctx| {
            if let DefaultModelErrorDecision::Retry { delay_ms } = ctx.default_decision {
                seen_clone.store(delay_ms as usize, Ordering::SeqCst);
            }
            ModelErrorDecision::use_default()
        });
        let cfg = retry_cfg(4, 10_000, true);
        let err = Error::model("transport", true);
        match evaluate_model_error_policy(base_input(&policy, &cfg, &err), || None) {
            EffectiveModelErrorAction::Retry { delay_ms } => {
                assert_eq!(delay_ms, seen_default.load(Ordering::SeqCst) as u64);
            }
            other => panic!("expected Retry, got {other:?}"),
        }

        // Custom delay > max_delay_ms is clamped to max_delay_ms.
        let clamp_policy = ModelErrorPolicy::custom(|_| ModelErrorDecision::retry_after_ms(999_999));
        let cfg_small = retry_cfg(4, 250, true);
        let non_retry = Error::model("model-error", false);
        match evaluate_model_error_policy(base_input(&clamp_policy, &cfg_small, &non_retry), || None) {
            EffectiveModelErrorAction::Retry { delay_ms } => assert_eq!(delay_ms, 250),
            other => panic!("expected clamped Retry(250), got {other:?}"),
        }
    }

    #[test]
    fn hard_ceilings_panic_isolation_and_non_model_error_bypass() {
        let always_retry = ModelErrorPolicy::custom(|_| ModelErrorDecision::retry_after_ms(10));
        let err = Error::model("model-error", false);

        // 1. max_attempts == 1 blocks retry
        let cfg1 = retry_cfg(1, 1000, true);
        assert!(matches!(
            evaluate_model_error_policy(base_input(&always_retry, &cfg1, &err), || None),
            EffectiveModelErrorAction::Fail
        ));

        // 2. had_delta && !retry_on_mid_stream blocks retry
        let cfg_no_mid = retry_cfg(4, 1000, false);
        let mut inp = base_input(&always_retry, &cfg_no_mid, &err);
        inp.had_delta = true;
        assert!(matches!(
            evaluate_model_error_policy(inp, || None),
            EffectiveModelErrorAction::Fail
        ));

        // 3. Exhausted max_turn_model_calls blocks retry
        let cfg4 = retry_cfg(4, 1000, true);
        let mut inp = base_input(&always_retry, &cfg4, &err);
        inp.has_model_call_budget = false;
        assert!(matches!(
            evaluate_model_error_policy(inp, || None),
            EffectiveModelErrorAction::Fail
        ));

        // 4. turnDurationMs <= 0 -> TurnDurationExceeded; 0 < rem <= delay -> Fail; rem > delay -> Retry
        assert!(matches!(
            evaluate_model_error_policy(base_input(&always_retry, &cfg4, &err), || Some(Duration::ZERO)),
            EffectiveModelErrorAction::TurnDurationExceeded
        ));
        assert!(matches!(
            evaluate_model_error_policy(base_input(&always_retry, &cfg4, &err), || Some(Duration::from_millis(10))),
            EffectiveModelErrorAction::Fail
        ));
        assert!(matches!(
            evaluate_model_error_policy(base_input(&always_retry, &cfg4, &err), || Some(Duration::from_millis(50))),
            EffectiveModelErrorAction::Retry { delay_ms: 10 }
        ));

        // 5. CompactAndRetry degrades to Fail on non-turn, already compacted, unconfigured, or no budget
        let always_compact = ModelErrorPolicy::custom(|_| ModelErrorDecision::compact_and_retry());
        let mut inp_sb = base_input(&always_compact, &cfg4, &err);
        inp_sb.purpose = ModelErrorPurpose::Sideband;
        assert!(matches!(
            evaluate_model_error_policy(inp_sb, || None),
            EffectiveModelErrorAction::Fail
        ));
        let mut inp_done = base_input(&always_compact, &cfg4, &err);
        inp_done.overflow_compacted = true;
        assert!(matches!(
            evaluate_model_error_policy(inp_done, || None),
            EffectiveModelErrorAction::Fail
        ));
        let mut inp_nocfg = base_input(&always_compact, &cfg4, &err);
        inp_nocfg.compaction_configured = false;
        assert!(matches!(
            evaluate_model_error_policy(inp_nocfg, || None),
            EffectiveModelErrorAction::Fail
        ));

        // 6. Panic isolation -> 400 invalid-model-error-policy { reason: "callback-threw" }
        let panic_policy = ModelErrorPolicy::custom(|_| panic!("boom inside policy"));
        match evaluate_model_error_policy(base_input(&panic_policy, &cfg4, &err), || None) {
            EffectiveModelErrorAction::PolicyError(e) => {
                assert_eq!(e.code, "invalid-model-error-policy");
                assert_eq!(e.status, 400);
                assert!(!e.is_model_error);
                assert_eq!(e.details, Some(json!({"reason": "callback-threw"})));
            }
            other => panic!("expected PolicyError, got {other:?}"),
        }

        // 7. Non-model ServiceError never invokes callback
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_c = Arc::clone(&calls);
        let spy = ModelErrorPolicy::custom(move |_| {
            calls_c.fetch_add(1, Ordering::SeqCst);
            ModelErrorDecision::retry()
        });
        let svc_err = Error::new("credential-failed", 500);
        assert!(matches!(
            evaluate_model_error_policy(base_input(&spy, &cfg4, &svc_err), || None),
            EffectiveModelErrorAction::Fail
        ));
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
}
