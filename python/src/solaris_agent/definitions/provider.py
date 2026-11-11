"""Provider declaration validation and provider/model catalog identity."""

import re
from urllib.parse import urlsplit

from ..errors import ServiceError
from ..util.json_copy import clone

_SCHEMES = ("bearer", "x-api-key")
_C0_OR_SPACE = re.compile("[\u0000-\u0020]")
# RFC 3986 has no production for these, and no parser here repairs them, so
# they are decided on the raw string. `urljoin` hands them to `yarl`, which
# rejects a backslash authority and cannot IDNA-encode a C1 host (aiohttp
# reports both as `InvalidUrlClientError`); every other case carries the
# illegal character into the host name and fails at DNS. The protocol layer
# folds all of them into one retryable `transport` failure, which reports a
# network fault for what is a declaration defect.
_ILLEGAL_CHARACTER = re.compile("[\\\\\u007f-\u009f\u00a0]")
# `%` must open a two-hex-digit escape: `%zz` and a trailing `%` survive
# parsing and composition unchanged, so they are decided on the raw string.
_ILLEGAL_PERCENT_ESCAPE = re.compile("%(?![0-9A-Fa-f]{2})")


def split_model(model) -> tuple[str, str]:
    """Split a "provider/model" key into its two non-empty parts."""
    if not isinstance(model, str) or "/" not in model:
        raise ServiceError("invalid-model")
    provider_id, model_id = model.split("/", 1)
    if not provider_id or not model_id:
        raise ServiceError("invalid-model")
    return provider_id, model_id


def _keys(value, allowed, code) -> None:
    if not isinstance(value, dict) or set(value) - allowed:
        raise ServiceError(code)


def _positive(value, code) -> None:
    limit = 2**53 - 1
    if isinstance(value, bool) or not isinstance(value, int) or value < 1 or value > limit:
        raise ServiceError(code)


# A declared stream ceiling replaces the formula and cannot lift the 64 MiB cap.
_MAX_STREAM_BYTES = 64 * 1024 * 1024


def _http_url(value) -> None:
    """Admit an `http`/`https` base URL that composes as declared.

    The protocol layer resolves `chat/completions` against this **raw**
    string, while `urlsplit` repairs what RFC 3986 forbids: a leading C0
    character or space is stripped, a tab or newline anywhere is dropped,
    `https://h/v1?` and `https://h#` lose their empty query and fragment,
    and `http://@h` loses its empty userinfo. An address admitted through
    one of those repairs would reach the wire in a different shape than the
    deployment wrote, so each is refused here instead.

    Characters RFC 3986 has no production for survive every one of those
    repairs, so they are decided on the raw string too: a backslash, DEL,
    a C1 control, a non-breaking space or a `%` that does not open a
    two-hex-digit escape. Admission therefore implies the protocol layer
    composes an address instead of folding a parser rejection into a
    retryable `transport` failure.
    """
    if not isinstance(value, str):
        raise ServiceError("invalid-provider-url")
    if _C0_OR_SPACE.search(value):
        raise ServiceError("invalid-provider-url")
    if _ILLEGAL_CHARACTER.search(value) or _ILLEGAL_PERCENT_ESCAPE.search(value):
        raise ServiceError("invalid-provider-url")
    if "?" in value or "#" in value:
        raise ServiceError("invalid-provider-url")
    try:
        url = urlsplit(value)
        url.port
    except ValueError:
        raise ServiceError("invalid-provider-url") from None
    if url.scheme not in ("http", "https") or not url.hostname:
        raise ServiceError("invalid-provider-url")
    if "@" in url.netloc:
        raise ServiceError("invalid-provider-url")


def _models(models) -> None:
    if not isinstance(models, list) or not models:
        raise ServiceError("invalid-models")
    ids = [model.get("id") if isinstance(model, dict) else None for model in models]
    if any(not isinstance(value, str) or not value for value in ids):
        raise ServiceError("invalid-models")
    if len(set(ids)) != len(ids):
        raise ServiceError("invalid-models")
    for model in models:
        _keys(model, {"id", "wireModelId", "contextTokens", "maxOutputTokens", "streamByteLimit"}, "invalid-model")
        if "wireModelId" in model and (not isinstance(model["wireModelId"], str) or not model["wireModelId"]):
            raise ServiceError("invalid-model")
        _positive(model.get("contextTokens"), "invalid-model")
        _positive(model.get("maxOutputTokens"), "invalid-model")
        if "streamByteLimit" in model:
            _positive(model["streamByteLimit"], "invalid-model")
            if model["streamByteLimit"] > _MAX_STREAM_BYTES:
                raise ServiceError("invalid-model")


def validate_provider(provider: dict) -> dict:
    """Validate one provider declaration and return an independent copy."""
    _keys(provider, {"id", "type", "baseUrl", "auth", "models", "outputLimitField"}, "invalid-provider")
    if not isinstance(provider.get("id"), str) or not provider["id"] or "/" in provider["id"]:
        raise ServiceError("invalid-provider-id")
    if provider.get("type", "chat-completions") != "chat-completions":
        raise ServiceError("unsupported-provider")
    _http_url(provider.get("baseUrl"))
    _keys(provider.get("auth"), {"scheme", "credentialRef"}, "invalid-auth")
    auth = provider["auth"]
    if auth.get("scheme") not in _SCHEMES:
        raise ServiceError("invalid-auth")
    if not isinstance(auth.get("credentialRef"), str) or not auth["credentialRef"]:
        raise ServiceError("invalid-auth")
    fields = ("max_tokens", "max_completion_tokens")
    if provider.get("outputLimitField", "max_completion_tokens") not in fields:
        raise ServiceError("invalid-output-limit-field")
    _models(provider.get("models"))
    return clone(provider)
