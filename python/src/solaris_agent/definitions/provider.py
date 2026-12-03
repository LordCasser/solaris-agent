"""Provider declaration validation and provider/model catalog identity."""

import hashlib
import json
import re
from typing import Any
from urllib.parse import urlsplit

from ..errors import ServiceError
from ..util.json_copy import clone
from .config_options import is_reasoning_effort

_SCHEMES = ("bearer", "x-api-key")
_PROVIDER_TYPES = ("chat-completions", "openai-responses", "anthropic-messages")
_INPUT_MODALITIES = ("text", "image")
_THINKING_BUDGET_EFFORTS = ("minimal", "low", "medium", "high", "xhigh", "max")
_MIN_THINKING_BUDGET = 1024
_MODEL_TRANSPORT_OVERRIDE_KEYS = frozenset({
    "type",
    "auth",
    "baseUrl",
    "endpoint",
    "outputLimitField",
})
_MODEL_KEYS = frozenset({
    "id",
    "wireModelId",
    "contextTokens",
    "maxOutputTokens",
    "streamByteLimit",
    "reasoningEfforts",
    "inputModalities",
    "thinkingBudgets",
}) | _MODEL_TRANSPORT_OVERRIDE_KEYS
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


def _allowed_output_limit_fields(provider_type: str) -> tuple[str, ...]:
    if provider_type == "chat-completions":
        return ("max_tokens", "max_completion_tokens")
    if provider_type == "openai-responses":
        return ("max_output_tokens",)
    return ("max_tokens",)


def _validate_output_limit_field(value: Any, provider_type: str) -> None:
    if type(value) is not str or value not in _allowed_output_limit_fields(provider_type):
        raise ServiceError("invalid-output-limit-field")


def default_output_limit_field(provider_type: str) -> str:
    """Return the wire default output-token limit field name for ``provider_type``."""
    if provider_type == "openai-responses":
        return "max_output_tokens"
    if provider_type == "anthropic-messages":
        return "max_tokens"
    return "max_completion_tokens"


_default_output_limit_field = default_output_limit_field


def strip_model_transport_overrides(entry: Any) -> Any:
    """Return a copy of a catalog model entry with the 5 transport override keys removed."""
    if not isinstance(entry, dict):
        return clone(entry)
    return {
        k: clone(v)
        for k, v in entry.items()
        if k not in _MODEL_TRANSPORT_OVERRIDE_KEYS
    }


def resolve_effective_provider(provider: Any, entry: Any) -> Any:
    """Resolve effective transport configuration for ``(provider, entry)`` idempotently.

    Preserves logical ``provider['id']``, strips the 5 transport override keys from
    every model entry in ``eff['models']`` (guaranteeing ``validate_provider(eff)``
    passes and custom ``Protocol`` decorator mutations survive delegation), resets
    ``outputLimitField`` when ``entry['type']`` differs from provider default type,
    replaces ``auth`` as a whole object, resolves ``baseUrl`` vs ``endpoint.url``
    with per-subfield ``query``/``headers`` inheritance, and tolerates partial or
    synthetic dict inputs safely.
    """
    if not isinstance(provider, dict):
        return clone(provider)
    ent = entry if isinstance(entry, dict) else {}

    eff: dict[str, Any] = {}
    if "id" in provider:
        eff["id"] = clone(provider["id"])

    raw_provider_type = provider.get("type")
    provider_type = (
        raw_provider_type
        if isinstance(raw_provider_type, str) and raw_provider_type
        else "chat-completions"
    )
    raw_entry_type = ent.get("type")
    effective_type = (
        raw_entry_type
        if isinstance(raw_entry_type, str) and raw_entry_type
        else provider_type
    )
    eff["type"] = effective_type

    if (
        "outputLimitField" in ent
        and isinstance(ent["outputLimitField"], str)
        and ent["outputLimitField"]
    ):
        eff["outputLimitField"] = ent["outputLimitField"]
    elif (
        effective_type == provider_type
        and "outputLimitField" in provider
        and isinstance(provider["outputLimitField"], str)
        and provider["outputLimitField"]
    ):
        eff["outputLimitField"] = provider["outputLimitField"]

    if "auth" in ent and ent["auth"] is not None:
        eff["auth"] = clone(ent["auth"])
    elif "auth" in provider and provider["auth"] is not None:
        eff["auth"] = clone(provider["auth"])

    prov_ep = provider.get("endpoint") if isinstance(provider.get("endpoint"), dict) else {}
    ent_ep = ent.get("endpoint") if isinstance(ent.get("endpoint"), dict) else {}

    has_eff_query = False
    eff_query: Any = None
    if "query" in ent_ep and ent_ep["query"] is not None:
        has_eff_query = True
        eff_query = clone(ent_ep["query"])
    elif "query" in prov_ep and prov_ep["query"] is not None:
        has_eff_query = True
        eff_query = clone(prov_ep["query"])

    has_eff_headers = False
    eff_headers: Any = None
    if "headers" in ent_ep and ent_ep["headers"] is not None:
        has_eff_headers = True
        eff_headers = clone(ent_ep["headers"])
    elif "headers" in prov_ep and prov_ep["headers"] is not None:
        has_eff_headers = True
        eff_headers = clone(prov_ep["headers"])

    if "baseUrl" in ent and ent["baseUrl"] is not None:
        eff["baseUrl"] = ent["baseUrl"]
        eff_ep: dict[str, Any] = {}
        if has_eff_query:
            eff_ep["query"] = eff_query
        if has_eff_headers:
            eff_ep["headers"] = eff_headers
        if eff_ep:
            eff["endpoint"] = eff_ep
    elif "url" in ent_ep and ent_ep["url"] is not None:
        eff_ep = {"url": ent_ep["url"]}
        if has_eff_query:
            eff_ep["query"] = eff_query
        if has_eff_headers:
            eff_ep["headers"] = eff_headers
        eff["endpoint"] = eff_ep
    elif "baseUrl" in provider and provider["baseUrl"] is not None:
        eff["baseUrl"] = provider["baseUrl"]
        eff_ep = {}
        if has_eff_query:
            eff_ep["query"] = eff_query
        if has_eff_headers:
            eff_ep["headers"] = eff_headers
        if eff_ep:
            eff["endpoint"] = eff_ep
    elif "url" in prov_ep and prov_ep["url"] is not None:
        eff_ep = {"url": prov_ep["url"]}
        if has_eff_query:
            eff_ep["query"] = eff_query
        if has_eff_headers:
            eff_ep["headers"] = eff_headers
        eff["endpoint"] = eff_ep
    else:
        eff_ep = {}
        if has_eff_query:
            eff_ep["query"] = eff_query
        if has_eff_headers:
            eff_ep["headers"] = eff_headers
        if eff_ep:
            eff["endpoint"] = eff_ep

    if isinstance(provider.get("models"), list):
        eff["models"] = [
            strip_model_transport_overrides(m) for m in provider["models"]
        ]

    return eff


def _models(
    models: Any,
    *,
    provider_type: str,
    provider_auth: dict[str, Any],
    provider_headers: dict[str, Any],
) -> None:
    if not isinstance(models, list) or not models:
        raise ServiceError("invalid-models")
    ids = [model.get("id") if isinstance(model, dict) else None for model in models]
    if any(not isinstance(value, str) or not value for value in ids):
        raise ServiceError("invalid-models")
    if len(set(ids)) != len(ids):
        raise ServiceError("invalid-models")
    for model in models:
        # Step 1: allowlisted 13 camelCase model keys.
        _keys(model, _MODEL_KEYS, "invalid-model")
        # Step 2: existing 8 capability/identity fields.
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

        # Step 3: model.type (explicit None rejected with 400 unsupported-provider).
        if "type" in model:
            mtype = model["type"]
            if type(mtype) is not str or mtype not in _PROVIDER_TYPES:
                raise ServiceError("unsupported-provider")
            effective_type = mtype
        else:
            effective_type = provider_type

        # Step 4: model.auth (explicit None rejected with 400 invalid-auth).
        if "auth" in model:
            _auth_header(model["auth"])
            effective_auth = model["auth"]
        else:
            effective_auth = provider_auth

        # Step 5: model.endpoint shape (explicit None rejected; empty {} is valid).
        model_endpoint: dict[str, Any] = {}
        if "endpoint" in model:
            raw_ep = model["endpoint"]
            if not isinstance(raw_ep, dict) or any(
                type(key) is not str or key not in {"url", "query", "headers"}
                for key in raw_ep
            ):
                raise ServiceError("invalid-endpoint")
            model_endpoint = raw_ep

        # Step 6: model.baseUrl vs model.endpoint.url mutual exclusion & URL syntax.
        has_base_url = "baseUrl" in model
        has_ep_url = "url" in model_endpoint
        if has_base_url and has_ep_url:
            raise ServiceError("invalid-provider-url")
        if has_base_url:
            _http_url(model["baseUrl"])
        if has_ep_url:
            _http_url(model_endpoint["url"])

        # Step 7: model.endpoint.query & model.endpoint.headers (strictly ONLY the 14
        # managed headers + 'x-api-key' + intra-object case-insensitive uniqueness;
        # auth.header conflict is deferred strictly to Step 9 on effective pairs).
        if "query" in model_endpoint:
            _endpoint_query(model_endpoint["query"])
        if "headers" in model_endpoint:
            _endpoint_headers(model_endpoint["headers"], None)

        # Step 8: model.outputLimitField validated against effective_type.
        if "outputLimitField" in model:
            _validate_output_limit_field(model["outputLimitField"], effective_type)

        # Step 9: cross-level effective auth.header vs effective endpoint.headers check.
        effective_headers = (
            model_endpoint["headers"] if "headers" in model_endpoint else provider_headers
        )
        if effective_auth.get("scheme") == "x-api-key" and "header" in effective_auth:
            eff_auth_header = effective_auth["header"].lower()
            if any(k.lower() == eff_auth_header for k in effective_headers):
                raise ServiceError("invalid-endpoint")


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
        _validate_output_limit_field(provider["outputLimitField"], ptype)
    _models(
        provider.get("models"),
        provider_type=ptype,
        provider_auth=provider["auth"],
        provider_headers=endpoint.get("headers", {}),
    )
    return clone(provider)


def model_binding_hash(model: str, provider: dict, entry: dict) -> str:
    """Fingerprint the full catalog key and its resolved provider and entry."""
    eff = resolve_effective_provider(provider, entry)
    endpoint = eff.get("endpoint", {})
    address = (
        {"url": endpoint["url"]} if "url" in endpoint
        else {"baseUrl": eff["baseUrl"]}
    )
    auth = eff["auth"]
    scheme = auth["scheme"]
    auth_header = (
        "authorization" if scheme == "bearer"
        else auth.get("header", "x-api-key").lower()
    )
    ptype = eff.get("type", "chat-completions")
    excluded = _MODEL_TRANSPORT_OVERRIDE_KEYS | {"inputModalities", "thinkingBudgets"}
    entry_desc = {
        "wireModelId": entry["id"],
        **{k: v for k, v in entry.items() if k not in excluded},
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
        "outputLimitField": eff.get(
            "outputLimitField", default_output_limit_field(ptype)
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
