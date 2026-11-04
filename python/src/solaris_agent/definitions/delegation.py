"""Delegation declaration: supervised child targets and recursion bounds."""

from ..errors import ServiceError
from .configuration import freeze_configuration
from .generation_channel import _NAME

_FIELDS = {"maxGeneration", "maxChildren", "targets"}
_LIMIT = 2**53 - 1


class Delegation:
    """Frozen delegation declaration of one channel."""

    def __init__(self, max_generation, max_children, targets):
        self.max_generation = max_generation
        self.max_children = max_children
        self.targets = targets


def parse_delegation(declaration) -> Delegation:
    """Validate and freeze one delegation declaration.

    `targets` maps each delegation target name to a plain conversation
    configuration (model, instructions, optional sampling and tools) that
    must declare its `end` schema: a child completes only through a valid
    end candidate, exactly like a workflow investigation.
    """
    if not isinstance(declaration, dict) or set(declaration) != _FIELDS:
        raise ServiceError("invalid-delegation")
    bounds = []
    for field in ("maxGeneration", "maxChildren"):
        value = declaration[field]
        if isinstance(value, bool) or not isinstance(value, int) \
                or not 0 <= value <= _LIMIT:
            raise ServiceError("invalid-delegation")
        bounds.append(value)
    if bounds[1] < 1:
        raise ServiceError("invalid-delegation")
    return Delegation(bounds[0], bounds[1], _targets(declaration["targets"]))


def _targets(declared) -> dict:
    """Freeze the target configurations; each must carry an end schema."""
    if not isinstance(declared, dict):
        raise ServiceError("invalid-delegation")
    targets = {}
    for name, value in declared.items():
        if not isinstance(name, str) or _NAME.fullmatch(name) is None:
            raise ServiceError("invalid-delegation")
        configuration = freeze_configuration(name, value)
        if configuration.end is None:
            raise ServiceError("invalid-delegation")
        targets[name] = configuration
    return targets
