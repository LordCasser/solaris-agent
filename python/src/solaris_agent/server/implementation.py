"""Per-channel implementation identity: the deployed declared-surface hash.

The availableHash is computed once at assembly from exactly the parts of one
channel's declared deployment that execute and recover the sessions bound to
it — its instructions, the resolved catalog model identity, the declared
user-tool names, the declared limits and sampling, each workflow/loop
configuration, the delegation targets and the loop interval. Tool names are
that declaration (sorted, de-duplicated), never the resolved face. A
conversation `tools` declaration keeps its three states in the descriptor:
`null` when omitted (inherit the ceiling), `[]` when explicitly empty, and
the sorted names when listed. Omitting `tools` and declaring `[]` are
different deployment statements, so they must not share a hash. An MCP
refresh replaces the resolved face and must not move this hash, so an
existing session is not implementation-drift merely because a server listed
or dropped a tool. Each model binding that uses a custom gateway also carries
its effective gateway configuration, including the credential reference.
Legacy provider bindings retain their original shape. Resolved credential
values, other channels' surfaces and callbacks stay out of the descriptor.

The descriptor is plain JSON and hashes through canonical serialization
(sorted keys, no whitespace), so the same declarations produce the same hash
across restarts and processes.
"""

import hashlib
import json


def _gateway_fields(provider) -> dict:
    """Add the effective gateway only when a routing extension is active."""
    endpoint = provider.get("endpoint", {})
    exact_url = endpoint.get("url")
    query = endpoint.get("query", {})
    headers = endpoint.get("headers", {})
    auth = provider.get("auth", {})
    default_header = (
        "authorization" if auth.get("scheme") == "bearer" else "x-api-key"
    )
    auth_header = auth.get("header", default_header).lower()
    if (
        exact_url is None and not query and not headers
        and auth_header == default_header
    ):
        return {}

    address = (
        {"baseUrl": provider["baseUrl"]} if exact_url is None else {"url": exact_url}
    )
    return {"gateway": {
        **address,
        "query": query,
        "headers": {name.lower(): value for name, value in headers.items()},
        "type": provider.get("type", "chat-completions"),
        "outputLimitField": provider.get(
            "outputLimitField", "max_completion_tokens"
        ),
        "auth": {
            "scheme": auth["scheme"],
            "header": auth_header,
            "credentialRef": auth["credentialRef"],
        },
    }}


def _model_identity(provider, entry) -> dict:
    """The resolved catalog identity a channel's requests freeze against."""
    return {"provider": provider["id"], "entry": entry,
            **_gateway_fields(provider)}


#: Declared limits that resumed work is re-checked against: a recovered turn
#: or investigation counts its original calls against the deployed ceiling.
#: `timeoutMs` and `maxQueuedInputs` only act at input admission (deadlines
#: are absolute on the input record), and `maxConcurrentTools` is snapshotted
#: into the session record at creation — a deployment changing any of those
#: cannot alter how an existing session executes or recovers, so it must not
#: make that session incompatible.
_RECOVERY_LIMITS = ("maxModelCalls", "maxToolCalls")


def _limits(limits) -> dict:
    return {name: limits[name] for name in _RECOVERY_LIMITS if name in limits}


def _declared_tools(names):
    """Declared tool names, sorted and de-duplicated; `None` stays `None`.

    The deployment identity is the declaration. The resolved face (inherited
    or intersected with the current registry) is a runtime binding and is
    not read here. An omitted conversation declaration (`None`) means
    "inherit the ceiling" and is a different statement from an explicit
    `[]` ("no user tools"), so the descriptor keeps `null` apart from an
    empty list. A registry refresh cannot change either.
    """
    if names is None:
        return None
    return sorted(set(names))


def _declared_deferred(names):
    """Non-empty deferred names, sorted and de-duplicated.

    Omission and an empty list both mean "every ordinary tool shown" and are
    one deployment statement, so neither enters the descriptor. A non-empty
    list is part of the channel's implementation binding: a directory
    refresh or a hit ordering never changes it.
    """
    if not names:
        return None
    return sorted(set(names))


def _configuration(config, provider) -> dict:
    """One named configuration or delegation target's execution identity."""
    deferred = _declared_deferred(config.deferred_tools)
    return {"instructions": config.instructions,
            "model": config.model,
            "sampling": dict(config.sampling),
            "tools": _declared_tools(config.tools),
            "end": config.end,
            **({} if deferred is None else {"deferredTools": deferred}),
            **_gateway_fields(provider)}


def _delegation(delegation) -> dict | None:
    """The delegation targets' declared conversations and recursion bounds."""
    if delegation is None:
        return None
    return {"targets": {name: _configuration(config, provider)
                        for name, (config, _entry, provider, _tools)
                        in delegation["targets"].items()},
            "maxGeneration": delegation["maxGeneration"],
            "maxChildren": delegation["maxChildren"]}


def implementation_descriptor(channel, provider, entry, tools, configurations,
                              delegation) -> dict:
    """The declared execution surface of one channel, as canonical JSON data.

    `provider`/`entry` are the channel-level resolved model bindings.
    `tools` is the resolved `ToolDefinition` face assembly still passes in;
    it is not part of the identity. Interactive tool names come from
    `channel.tools`; workflow/loop configuration and delegation-target names
    come from each configuration's declared `tools`, which keeps its
    declared state: `None` (omitted, inherit), `[]` (explicitly empty) or
    the sorted names. Generation and loop channels carry no user tools at
    channel level.
    """
    del tools
    if channel.kind in ("generation", "interactive"):
        descriptor = {"kind": channel.kind,
                      "instructions": channel.instructions,
                      "model": _model_identity(provider, entry),
                      "sampling": dict(channel.sampling),
                      "limits": _limits(channel.limits)}
        if channel.kind == "interactive":
            descriptor["tools"] = _declared_tools(channel.tools)
            deferred = _declared_deferred(
                getattr(channel, "deferred_tools", None))
            if deferred is not None:
                descriptor["deferredTools"] = deferred
            descriptor["delegation"] = _delegation(delegation)
    else:
        descriptor = {"kind": channel.kind,
                      "limits": _limits(channel.limits),
                      "configurations": {name: _configuration(config, provider)
                                         for name, (config, _entry, provider,
                                                    _tools)
                                         in configurations.items()},
                      "delegation": _delegation(delegation)}
        if channel.kind == "loop":
            descriptor["intervalMs"] = channel.interval_ms
    return descriptor


def implementation_hash(descriptor) -> str:
    """The stable sha256 of one descriptor's canonical JSON form."""
    canonical = json.dumps(descriptor, ensure_ascii=False, sort_keys=True,
                           separators=(",", ":"), allow_nan=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()
