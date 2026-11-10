"""Pure binding and execution-config projections over deployment snapshots."""
from ..config import clone, model_key
from ..errors import ServiceError



def selected_knowledge(config: dict, item: dict) -> list[dict]:
    selected = item.get("configurationValues", {}).get("knowledge", [])
    return [*config["knowledge"], *[
        dict(source="skill:" + skill_id, text=config["skillContents"][skill_id])
        for skill_id in selected
    ]]

def execution_config(config: dict, kind: str, item: dict) -> dict:
    """Project the frozen per-input selections over a deployment snapshot."""
    config = clone(config)
    values = item.get("configurationValues", {})
    for selector, selection in values.get("conversations", {}).items():
        configuration = config["configurations"].get(selector)
        if not configuration:
            continue
        if "instructions" in selection:
            configuration["instructions"] = config["configuration"]["conversations"][selector]["instructions"][selection["instructions"]]["value"]
        if "model" in selection:
            provider_id, model_id = model_key(selection["model"])
            configuration["model"] = selection["model"]
            configuration["provider"] = clone(config["configurationModels"][selection["model"]])
            catalog = next(model for model in configuration["provider"]["models"] if model["id"] == model_id)
            configuration["sampling"]["maxOutputTokens"] = min(configuration["sampling"]["maxOutputTokens"], catalog["maxOutputTokens"])
        if "maxOutputTokens" in selection:
            configuration["sampling"]["maxOutputTokens"] = selection["maxOutputTokens"]
    config["limits"].update({key: value for key, value in values.get("limits", {}).items()
                             if key not in ("maxModelCalls", "maxToolCalls")})
    for field, selected in values.get("delegation", {}).items():
        if field in config.get("delegation", {}):
            config["delegation"][field] = selected
    if "knowledge" in values:
        config["knowledge"] = selected_knowledge(config, item)
    return config

def binding_snapshot(records, init: dict, binding_id: str | None = None) -> dict:
    if binding_id is None:
        binding_id = records.get("binding", {}).get("id", "initial")
    if binding_id == "initial":
        return {"id": "initial", "implementationHash": init["implementationHash"], "config": init["config"]}
    binding = records.get("binding:" + binding_id)
    if not isinstance(binding, dict) or binding.get("id") != binding_id:
        raise ServiceError("corrupt-session", 503)
    return binding
