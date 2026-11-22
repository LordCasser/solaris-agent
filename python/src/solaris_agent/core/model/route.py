"""Resolve one complete catalog key to the provider and entry that send it.

The bound range is the session's current ``_bound_routes`` map: the same
positions ``_configuration_models`` already exposes. A fresh selection and
a persisted send both take that one pair. HTTP still uses the frozen wire
name; this module does not read a response model or a wire name backwards.
"""

from ...definitions.provider import model_binding_hash
from ...errors import ServiceError

#: Private field ``build_request`` stores. Absence means a legacy record:
#: its provider must still be the carrier's. A stored value is compared with
#: ``model_binding_hash`` of the current pair before a send.
FINGERPRINT_FIELD = "modelBindingHash"


def wire_name(entry) -> str:
    """The wire model one catalog entry actually sends."""
    wire = entry.get("wireModelId", entry.get("id"))
    if not isinstance(wire, str) or not wire:
        return ""
    return wire


def bound_pair(session, model):
    """``(provider, entry)`` for one complete key, or None when unbound."""
    if not isinstance(model, str) or not model:
        return None
    found = session._bound_routes().get(model)
    if not isinstance(found, tuple) or len(found) != 2:
        return None
    provider, entry = found
    if (not isinstance(provider, dict) or not isinstance(entry, dict)
            or "maxOutputTokens" not in entry):
        return None
    return provider, entry


def same_provider(left, right) -> bool:
    """Whether two provider objects are the same catalog provider."""
    if left is right:
        return True
    if not isinstance(left, dict) or not isinstance(right, dict):
        return False
    identifier = left.get("id")
    return (isinstance(identifier, str) and bool(identifier)
            and identifier == right.get("id"))


def stored_hash(request):
    """The private binding hash on one request, or None when it has none."""
    if not isinstance(request, dict):
        return None
    value = request.get(FINGERPRINT_FIELD)
    if not isinstance(value, str) or not value:
        return None
    return value


def route_selected(session, model):
    """The pair a newly chosen complete key must use. Missing is corrupt."""
    pair = bound_pair(session, model)
    if pair is None:
        raise ServiceError("corrupt-session", 503)
    return pair


def route_persisted(session, request, carrier_provider):
    """The pair a persisted request may send, before credentials or HTTP.

    The catalog entry's wire name must equal ``request['wireModel']``.
    A stored ``modelBindingHash`` must equal ``model_binding_hash`` of the
    current pair: a match may use another provider, a mismatch refuses.
    Without that hash, the provider must still be the original carrier's.
    A different provider, a missing entry, a wire mismatch, or a hash
    mismatch is ``implementation-incompatible`` and nothing is sent.
    """
    model = request.get("model") if isinstance(request, dict) else None
    pair = bound_pair(session, model) if isinstance(model, str) else None
    wire = request.get("wireModel") if isinstance(request, dict) else None
    if pair is None or not isinstance(wire, str) or wire_name(pair[1]) != wire:
        raise ServiceError("implementation-incompatible", 409)
    digest = stored_hash(request)
    if digest is not None:
        if digest != model_binding_hash(model, pair[0], pair[1]):
            raise ServiceError("implementation-incompatible", 409)
        return pair
    if not same_provider(pair[0], carrier_provider):
        raise ServiceError("implementation-incompatible", 409)
    return pair
