"""Per-channel implementation identity: the deployed declared-surface hash.

The availableHash is computed once at assembly from exactly the parts of one
channel's resolved deployment that execute and recover the sessions bound to
it — its instructions, the resolved catalog model identity, the resolved
user-tool names, the declared limits and sampling, each workflow/loop
configuration, the delegation targets and the loop interval. Everything else
(serve-side transport declarations of providers, other channels' surfaces,
credential values, callbacks) stays out, so an unrelated channel or assembly
change can never make a session incompatible.

The descriptor is plain JSON and hashes through canonical serialization
(sorted keys, no whitespace), so the same declarations produce the same hash
across restarts and processes.
"""

import hashlib
import json


def _model_identity(provider, entry) -> dict:
    """The resolved catalog identity a channel's requests freeze against."""
    return {"provider": provider["id"], "entry": entry}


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


def _configuration(config, tools) -> dict:
    """One workflow/loop configuration's execution-relevant declaration."""
    return {"instructions": config.instructions,
            "model": config.model,
            "sampling": dict(config.sampling),
            "tools": sorted(tool.name for tool in tools),
            "end": config.end}


def _delegation(delegation) -> dict | None:
    """The delegation targets' resolved conversations and recursion bounds."""
    if delegation is None:
        return None
    return {"targets": {name: _configuration(config, tools)
                        for name, (config, _entry, _provider, tools)
                        in delegation["targets"].items()},
            "maxGeneration": delegation["maxGeneration"],
            "maxChildren": delegation["maxChildren"]}


def implementation_descriptor(channel, provider, entry, tools, configurations,
                              delegation) -> dict:
    """The declared execution surface of one channel, as canonical JSON data.

    `provider`/`entry`/`tools` are the channel-level resolved bindings;
    `configurations` and `delegation` carry their per-configuration resolved
    faces. Generation and loop channels carry no user tools; workflow and
    loop declare none at channel level.
    """
    if channel.kind in ("generation", "interactive"):
        descriptor = {"kind": channel.kind,
                      "instructions": channel.instructions,
                      "model": _model_identity(provider, entry),
                      "sampling": dict(channel.sampling),
                      "limits": _limits(channel.limits)}
        if channel.kind == "interactive":
            descriptor["tools"] = sorted(tool.name for tool in tools)
            descriptor["delegation"] = _delegation(delegation)
    else:
        descriptor = {"kind": channel.kind,
                      "limits": _limits(channel.limits),
                      "configurations": {name: _configuration(config, tools)
                                         for name, (config, _entry, _provider,
                                                    tools)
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
