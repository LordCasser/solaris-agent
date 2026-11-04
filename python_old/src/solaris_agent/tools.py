from dataclasses import dataclass
from typing import Callable
from jsonschema import Draft202012Validator, Draft7Validator
from .config import clone, identifier, positive
from .errors import ServiceError


@dataclass(frozen=True)
class Tool:
    spec: dict
    parse_arguments: Callable
    execute: Callable
    to_model: Callable | None = None
    bind: Callable | None = None

    @property
    def name(self):
        return self.spec["name"]


def define_tool(*, name, description, parameters, execute, parse_arguments=lambda x: x,
                replay="never", sources=(), max_model_output_bytes=None, parallel=False,
                to_model=None) -> Tool:
    identifier(name)
    if name in ("read_artifact", "end", "conversation_create", "conversation_observe", "conversation_cancel", "conversation_message"):
        raise ServiceError("reserved-tool-name")
    if parallel or replay not in ("safe", "never") or parameters.get("type") != "object":
        raise ServiceError("invalid-tool")
    if not isinstance(description, str) or not callable(parse_arguments) or not callable(execute) or (to_model is not None and not callable(to_model)):
        raise ServiceError("invalid-tool")
    if not isinstance(sources, (list, tuple)) or any(not isinstance(source, str) or not source for source in sources) or len(set(sources)) != len(sources):
        raise ServiceError("invalid-tool-sources")
    schema = clone(parameters)
    validator_type = Draft7Validator if schema.get("$schema") == "http://json-schema.org/draft-07/schema#" else Draft202012Validator
    validator_type.check_schema(schema)
    validator = validator_type(schema)

    def parse(value):
        try:
            validator.validate(value)
            result = clone(parse_arguments(clone(value)))
            validator.validate(result)
            return result
        except Exception:
            raise ServiceError("invalid-tool-arguments") from None

    spec = dict(name=name, description=description, parameters=clone(schema), replay=replay, sources=list(sources))
    if max_model_output_bytes is not None:
        positive(max_model_output_bytes)
        spec["maxModelOutputBytes"] = max_model_output_bytes
    return Tool(spec, parse, execute, to_model)


def bounded_text(text, limit, reference=None):
    data = text.encode()
    suffix = f"\n[Saved evidence: artifactRef={reference}]" if reference else ""
    if len(data) + len(suffix.encode()) <= limit:
        return text + suffix
    suffix = f"\n[Omitted; artifactRef={reference}]" if reference else "\n[Omitted; evidence retained in the session]"
    remaining = limit - len(suffix.encode())
    if remaining < 0:
        raise ServiceError("tool-output-budget")
    return data[:remaining].decode("utf-8", errors="ignore") + suffix
