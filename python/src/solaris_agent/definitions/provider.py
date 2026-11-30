"""Provider declaration validation and provider/model catalog identity."""

import hashlib
import json
import re
from urllib.parse import urlsplit

from ..errors import ServiceError
from ..util.json_copy import clone
from .config_options import is_reasoning_effort

_SCHEMES = ("bearer", "x-api-key")
_PROVIDER_TYPES = ("chat-completions", "openai-responses", "anthropic-messages")
_INPUT_MODALITIES = ("text", "image")
_THINKING_BUDGET_EFFORTS = ("minimal", "low", "medium", "high", "xhigh", "max")
_MIN_THINKING_BUDGET = 1024
_HEADER_NAME = re.compile(r"[!#$%&'*+\-.^_`|~0-9A-Za-z]+")
_PRINTABLE_ASCII = re.compile(r"[ -~]+")
_MANAGED_HEADERS = frozenset({
    "authorization", "content-type", "accept", "host", "content-length",
    "transfer-encoding", "connection", "proxy-connection", "proxy-authorization",
    "keep-alive", "te", "trailer", "upgrade", "expect",
})
_AUTH_RESERVED_HEADERS = _MANAGED_HEADERS | {"cookie", "set-cookie"}
_ENDPOINT_RESERVED_HEADERS = _MANAGED_HEADERS | {"x-api-key"}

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
    """Admit an HTTP(S) address with its declared components intact.

    The address is kept as a raw string. `urlsplit` strips leading C0
    characters and spaces and drops tabs and newlines. Check the raw string
    for these characters and for the delimiters of query, fragment and
    userinfo, including when those components are empty.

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
        value.encode("utf-8")
        url = urlsplit(value)
        url.port
    except ValueError:
        raise ServiceError("invalid-provider-url") from None
    if url.scheme not in ("http", "https") or not url.hostname:
        raise ServiceError("invalid-provider-url")
    if "@" in url.netloc:
        raise ServiceError("invalid-provider-url")


def _header_name(value, code: str) -> str:
    if type(value) is not str or not _HEADER_NAME.fullmatch(value):
        raise ServiceError(code)
    return value.lower()


def _auth_header(auth) -> str | None:
    _keys(auth, {"scheme", "credentialRef", "header"}, "invalid-auth")
    scheme = auth.get("scheme")
    if scheme not in _SCHEMES:
        raise ServiceError("invalid-auth")
    if not isinstance(auth.get("credentialRef"), str) or not auth["credentialRef"]:
        raise ServiceError("invalid-auth")
    if "header" not in auth:
        return None
    if scheme != "x-api-key":
        raise ServiceError("invalid-auth")
    name = _header_name(auth["header"], "invalid-auth")
    if name in _AUTH_RESERVED_HEADERS:
        raise ServiceError("invalid-auth")
    return name


def _endpoint_query(query) -> None:
    if not isinstance(query, dict):
        raise ServiceError("invalid-endpoint")
    for key, value in query.items():
        if type(key) is not str or not key or type(value) is not str:
            raise ServiceError("invalid-endpoint")
        try:
            key.encode("utf-8")
            value.encode("utf-8")
        except UnicodeEncodeError:
            raise ServiceError("invalid-endpoint") from None


def _endpoint_headers(headers, auth_header: str | None) -> None:
    if not isinstance(headers, dict):
        raise ServiceError("invalid-endpoint")
    used = set(_ENDPOINT_RESERVED_HEADERS)
    if auth_header is not None:
        used.add(auth_header)
    for key, value in headers.items():
        name = _header_name(key, "invalid-endpoint")
        if name in used:
            raise ServiceError("invalid-endpoint")
        if (
            type(value) is not str
            or not _PRINTABLE_ASCII.fullmatch(value)
            or value != value.strip(" ")
        ):
            raise ServiceError("invalid-endpoint")
        used.add(name)


def model_supports_image(entry: dict) -> bool:
    """True when catalog model entry declares ``'image'`` in ``inputModalities``."""
    mods = entry.get("inputModalities")
    return isinstance(mods, (list, tuple)) and "image" in mods


def _models(models) -> None:
    if not isinstance(models, list) or not models:
        raise ServiceError("invalid-models")
    ids = [model.get("id") if isinstance(model, dict) else None for model in models]
    if any(not isinstance(value, str) or not value for value in ids):
        raise ServiceError("invalid-models")
    if len(set(ids)) != len(ids):
        raise ServiceError("invalid-models")
    for model in models:
        _keys(
            model,
            {
                "id",
                "wireModelId",
                "contextTokens",
                "maxOutputTokens",
                "streamByteLimit",
                "reasoningEfforts",
                "inputModalities",
                "thinkingBudgets",
            },
            "invalid-model",
        )
        if "wireModelId" in model and (not isinstance(model["wireModelId"], str) or not model["wireModelId"]):
            raise ServiceError("invalid-model")
        _positive(model.get("contextTokens"), "invalid-model")
        _positive(model.get("maxOutputTokens"), "invalid-model")
        if "streamByteLimit" in model:
            _positive(model["streamByteLimit"], "invalid-model")
            if model["streamByteLimit"] > _MAX_STREAM_BYTES:
                raise ServiceError("invalid-model")
        if "reasoningEfforts" in model:
            efforts = model["reasoningEfforts"]
            if (
                not isinstance(efforts, list)
                or not efforts
                or any(not is_reasoning_effort(item) for item in efforts)
                or len(set(efforts)) != len(efforts)
            ):
                raise ServiceError("invalid-model")
        if "inputModalities" in model:
            modalities = model["inputModalities"]
            if (
                not isinstance(modalities, list)
                or not modalities
                or any(type(item) is not str or item not in _INPUT_MODALITIES for item in modalities)
                or len(set(modalities)) != len(modalities)
                or "text" not in modalities
            ):
                raise ServiceError("invalid-model")
        if "thinkingBudgets" in model:
            budgets = model["thinkingBudgets"]
            if not isinstance(budgets, dict):
                raise ServiceError("invalid-model")
            limit = 2**53 - 1
            for effort_key, budget_val in budgets.items():
                if (
                    type(effort_key) is not str
                    or effort_key not in _THINKING_BUDGET_EFFORTS
                    or type(budget_val) is not int
                    or budget_val < _MIN_THINKING_BUDGET
                    or budget_val > limit
                ):
                    raise ServiceError("invalid-model")


def _default_output_limit_field(provider_type: str) -> str:
    if provider_type == "openai-responses":
        return "max_output_tokens"
    if provider_type == "anthropic-messages":
        return "max_tokens"
    return "max_completion_tokens"


def validate_provider(provider: dict) -> dict:
    """Validate one provider declaration and return an independent copy."""
    _keys(
        provider,
        {"id", "type", "baseUrl", "endpoint", "auth", "models", "outputLimitField"},
        "invalid-provider",
    )
    if not isinstance(provider.get("id"), str) or not provider["id"] or "/" in provider["id"]:
        raise ServiceError("invalid-provider-id")
    ptype = provider["type"] if "type" in provider else "chat-completions"
    if type(ptype) is not str or ptype not in _PROVIDER_TYPES:
        raise ServiceError("unsupported-provider")
    endpoint = provider.get("endpoint", {})
    if not isinstance(endpoint, dict) or any(
        type(key) is not str or key not in {"url", "query", "headers"}
        for key in endpoint
    ):
        raise ServiceError("invalid-endpoint")
    has_base_url = "baseUrl" in provider
    if has_base_url == ("url" in endpoint):
        raise ServiceError("invalid-provider-url")
    _http_url(provider["baseUrl"] if has_base_url else endpoint["url"])
    auth_header = _auth_header(provider.get("auth"))
    _endpoint_query(endpoint.get("query", {}))
    _endpoint_headers(endpoint.get("headers", {}), auth_header)
    if "outputLimitField" in provider:
        olf = provider["outputLimitField"]
        if ptype == "chat-completions":
            allowed_olf: tuple[str, ...] = ("max_tokens", "max_completion_tokens")
        elif ptype == "openai-responses":
            allowed_olf = ("max_output_tokens",)
        else:
            allowed_olf = ("max_tokens",)
        if type(olf) is not str or olf not in allowed_olf:
            raise ServiceError("invalid-output-limit-field")
    _models(provider.get("models"))
    return clone(provider)


def model_binding_hash(model: str, provider: dict, entry: dict) -> str:
    """Fingerprint the full catalog key and its resolved provider and entry."""
    endpoint = provider.get("endpoint", {})
    address = (
        {"url": endpoint["url"]} if "url" in endpoint
        else {"baseUrl": provider["baseUrl"]}
    )
    auth = provider["auth"]
    scheme = auth["scheme"]
    auth_header = (
        "authorization" if scheme == "bearer"
        else auth.get("header", "x-api-key").lower()
    )
    ptype = provider.get("type", "chat-completions")
    entry_desc = {
        "wireModelId": entry["id"],
        **{k: v for k, v in entry.items() if k not in ("inputModalities", "thinkingBudgets")},
    }
    if "inputModalities" in entry and set(entry["inputModalities"]) != {"text"}:
        entry_desc["inputModalities"] = sorted(entry["inputModalities"])
    if "thinkingBudgets" in entry and entry["thinkingBudgets"]:
        entry_desc["thinkingBudgets"] = dict(entry["thinkingBudgets"])
    descriptor = {
        "model": model,
        "entry": entry_desc,
        **address,
        "query": endpoint.get("query", {}),
        "headers": {
            name.lower(): value
            for name, value in endpoint.get("headers", {}).items()
        },
        "type": ptype,
        "outputLimitField": provider.get(
            "outputLimitField", _default_output_limit_field(ptype)
        ),
        "auth": {
            "scheme": scheme,
            "header": auth_header,
            "credentialRef": auth["credentialRef"],
        },
    }
    canonical = json.dumps(
        descriptor, ensure_ascii=False, sort_keys=True,
        separators=(",", ":"), allow_nan=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
