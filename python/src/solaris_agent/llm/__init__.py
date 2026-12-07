"""Built-in streaming model wire protocols, model attempt runner, proxy config, diagnostics, and default router."""

from .anthropic_messages import AnthropicMessages
from .attempt import (
    RETRYABLE_MODEL_CODES,
    build_attempt_retry_event,
    compute_retry_delay_ms,
    is_retryable_model_error,
    run_model_attempt,
)
from .chat_completions import ChatCompletions
from .default_protocol import DefaultProtocol
from .estimate import estimate_input_tokens
from .openai_responses import OpenAIResponses
from .proxy import ProxyConfig, ProxyMode, normalize_proxy_config, resolve_proxy_for_url
from .transport_diagnostics import (
    INVALID_STREAM_REASONS,
    MAX_RETRY_AFTER_MS,
    MAX_UPSTREAM_MESSAGE_BYTES,
    TRANSPORT_SOURCES,
    invalid_stream_error,
    parse_retry_after_ms,
    public_diagnostics,
    truncate_utf8_bytes,
)

__all__ = [
    "AnthropicMessages",
    "ChatCompletions",
    "DefaultProtocol",
    "INVALID_STREAM_REASONS",
    "MAX_RETRY_AFTER_MS",
    "MAX_UPSTREAM_MESSAGE_BYTES",
    "OpenAIResponses",
    "ProxyConfig",
    "ProxyMode",
    "RETRYABLE_MODEL_CODES",
    "TRANSPORT_SOURCES",
    "build_attempt_retry_event",
    "compute_retry_delay_ms",
    "estimate_input_tokens",
    "invalid_stream_error",
    "is_retryable_model_error",
    "normalize_proxy_config",
    "parse_retry_after_ms",
    "public_diagnostics",
    "resolve_proxy_for_url",
    "run_model_attempt",
    "truncate_utf8_bytes",
]
