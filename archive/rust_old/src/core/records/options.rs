//! Session-configuration declaration: public options projection, skill
//! freezing, and declaration/values/effective validation.

use serde_json::{Map, Value, json};
use std::{
    collections::BTreeMap,
    fs,
    path::{Path, PathBuf},
};

use crate::{Result, error::Error};

fn invalid() -> Error {
    Error::new("invalid-configuration", 400)
}

pub(crate) fn options(declaration: &Value) -> Value {
    if !declaration.is_object() {
        return json!({});
    }
    let mut result = declaration.clone();
    if let Some(conversations) = result["conversations"].as_object_mut() {
        for conversation in conversations.values_mut() {
            if let Some(instructions) = conversation["instructions"].as_object_mut() {
                for (id, preset) in instructions.iter_mut() {
                    let label = preset.get("label").cloned().unwrap_or_else(|| json!(id));
                    *preset = json!({"label":label});
                }
            }
        }
    }
    if let Some(knowledge) = result.get_mut("knowledge") {
        let ids = knowledge.get("ids").cloned().unwrap_or(Value::Null);
        *knowledge = ids
            .as_array()
            .cloned()
            .map(Value::Array)
            .unwrap_or_else(|| json!([]));
    }
    result
}

pub(crate) fn freeze_skills(declaration: &mut Value) -> Result<()> {
    let Some(knowledge) = declaration.get_mut("knowledge") else {
        return Ok(());
    };
    let Some(root) = knowledge
        .get("directory")
        .and_then(Value::as_str)
        .map(PathBuf::from)
    else {
        return Ok(());
    };
    if fs::symlink_metadata(root.join("SKILL.md"))
        .is_ok_and(|metadata| metadata.file_type().is_file())
    {
        return Err(invalid());
    }
    let mut skills = BTreeMap::new();
    scan_skills(&root, &root, &mut skills)?;
    if let Some(ids) = knowledge.get("ids") {
        let ids = ids.as_array().ok_or_else(invalid)?;
        let mut seen = std::collections::BTreeSet::new();
        for id in ids {
            let id = id
                .as_str()
                .filter(|id| !id.is_empty())
                .ok_or_else(invalid)?;
            if !seen.insert(id) || !skills.contains_key(id) {
                return Err(invalid());
            }
        }
        skills.retain(|id, _| seen.contains(id.as_str()));
    }
    let ids = skills.keys().cloned().collect::<Vec<_>>();
    *knowledge = json!({"ids":ids,"catalog":skills});
    Ok(())
}

fn scan_skills(root: &Path, directory: &Path, skills: &mut BTreeMap<String, String>) -> Result<()> {
    for entry in fs::read_dir(directory).map_err(|_| invalid())? {
        let entry = entry.map_err(|_| invalid())?;
        let ty = entry.file_type().map_err(|_| invalid())?;
        if ty.is_symlink() {
            continue;
        }
        if ty.is_dir() {
            scan_skills(root, &entry.path(), skills)?;
        } else if ty.is_file() && entry.file_name() == "SKILL.md" {
            let path = entry.path();
            let relative = path
                .parent()
                .and_then(|p| p.strip_prefix(root).ok())
                .ok_or_else(invalid)?;
            if relative.as_os_str().is_empty() {
                return Err(invalid());
            }
            let id = relative
                .components()
                .map(|part| part.as_os_str().to_string_lossy())
                .collect::<Vec<_>>()
                .join("/");
            let body = fs::read_to_string(entry.path()).map_err(|_| invalid())?;
            skills.insert(id, body);
        }
    }
    Ok(())
}

fn keys(value: &Value, allowed: &[&str]) -> Result<()> {
    let object = value.as_object().ok_or_else(invalid)?;
    if object.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(invalid());
    }
    Ok(())
}
fn valid_int(value: &Value, range: &Value) -> bool {
    value
        .as_u64()
        .filter(|n| *n <= 9_007_199_254_740_991)
        .is_some_and(|n| {
            n >= range["min"].as_u64().unwrap_or(0) && n <= range["max"].as_u64().unwrap_or(0)
        })
}
fn string_array(value: &Value) -> Result<()> {
    let values = value.as_array().ok_or_else(invalid)?;
    string_values(values)
}
fn string_values(values: &[Value]) -> Result<()> {
    let mut seen = std::collections::BTreeSet::new();
    for value in values {
        let value = value
            .as_str()
            .filter(|v| !v.is_empty())
            .ok_or_else(invalid)?;
        if !seen.insert(value) {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(crate) fn validate_values(declaration: &Value, values: &Value, channel: &Value) -> Result<()> {
    if !declaration.is_object() {
        if values.as_object().is_some_and(Map::is_empty) {
            return Ok(());
        }
        return Err(invalid());
    }
    keys(
        values,
        &["conversations", "limits", "delegation", "knowledge"],
    )?;
    if let Some(selected) = values.get("conversations") {
        if declaration.get("conversations").is_none() {
            return Err(invalid());
        }
        let selected = selected.as_object().ok_or_else(invalid)?;
        for (name, value) in selected {
            let options = declaration["conversations"].get(name).ok_or_else(invalid)?;
            keys(
                value,
                &["instructions", "model", "maxOutputTokens", "tools"],
            )?;
            if value
                .as_object()
                .unwrap()
                .keys()
                .any(|field| options.get(field).is_none())
            {
                return Err(invalid());
            }
            if let Some(id) = value.get("instructions") {
                let id = id.as_str().ok_or_else(invalid)?;
                if options["instructions"].get(id).is_none() {
                    return Err(invalid());
                }
            }
            if let Some(model) = value.get("model") {
                let model = model.as_str().ok_or_else(invalid)?;
                if !options["model"]
                    .as_array()
                    .is_some_and(|items| items.iter().any(|m| m == model))
                {
                    return Err(invalid());
                }
            }
            if let Some(tokens) = value.get("maxOutputTokens") {
                if !valid_int(tokens, &options["maxOutputTokens"]) {
                    return Err(invalid());
                }
            }
            if let Some(tools) = value.get("tools") {
                string_array(tools)?;
                if !tools.as_array().unwrap().iter().all(|tool| {
                    options["tools"]
                        .as_array()
                        .is_some_and(|items| items.contains(tool))
                }) {
                    return Err(invalid());
                }
            }
        }
    }
    if let Some(selected) = values.get("conversations").and_then(Value::as_object) {
        for (selector, selection) in selected {
            let role = if let Some(role) = channel["configurations"].get(selector) {
                role
            } else if selector == "generate" && channel["generate"].is_object() {
                &channel["generate"]
            } else if let Some(target) = selector.strip_prefix("delegate:") {
                &channel["delegation"]["targets"][target]
            } else {
                return Err(invalid());
            };
            let model = selection.get("model").unwrap_or(&role["model"]);
            let (provider_id, model_id) = model
                .as_str()
                .and_then(|model| model.split_once('/'))
                .ok_or_else(invalid)?;
            let catalog = channel["sessionConfigurationProviders"]
                .as_array()
                .and_then(|providers| {
                    providers
                        .iter()
                        .find(|provider| provider["id"] == provider_id)
                })
                .and_then(|provider| provider["models"].as_array())
                .and_then(|models| models.iter().find(|model| model["id"] == model_id))
                .ok_or_else(invalid)?;
            let output = selection
                .get("maxOutputTokens")
                .and_then(Value::as_u64)
                .unwrap_or(role["sampling"]["maxOutputTokens"].as_u64().unwrap_or(0));
            let headroom = role["context"]["headroomTokens"]
                .as_u64()
                .unwrap_or(channel["limits"]["headroomTokens"].as_u64().unwrap_or(0));
            if output > catalog["maxOutputTokens"].as_u64().unwrap_or(0)
                || output
                    .checked_add(headroom)
                    .is_none_or(|budget| budget > catalog["contextTokens"].as_u64().unwrap_or(0))
            {
                return Err(invalid());
            }
        }
    }
    if let Some(selected) = values.get("limits") {
        if declaration.get("limits").is_none() {
            return Err(invalid());
        }
        let selected = selected.as_object().ok_or_else(invalid)?;
        for (name, value) in selected {
            let range = declaration["limits"].get(name).ok_or_else(invalid)?;
            if !valid_int(value, range) {
                return Err(invalid());
            }
        }
    }
    if let Some(selected) = values.get("delegation") {
        if declaration.get("delegation").is_none() {
            return Err(invalid());
        }
        keys(selected, &["maxGeneration", "maxChildren", "targets"])?;
        for name in ["maxGeneration", "maxChildren"] {
            if let Some(value) = selected.get(name) {
                if !valid_int(value, &declaration["delegation"][name]) {
                    return Err(invalid());
                }
            }
        }
        if let Some(targets) = selected.get("targets") {
            string_array(targets)?;
            if !targets.as_array().unwrap().iter().all(|target| {
                declaration["delegation"]["targets"]
                    .as_array()
                    .is_some_and(|items| items.contains(target))
            }) {
                return Err(invalid());
            }
        }
    }
    if let Some(selected) = values.get("knowledge") {
        if declaration.get("knowledge").is_none() {
            return Err(invalid());
        }
        string_array(selected)?;
        if !selected.as_array().unwrap().iter().all(|id| {
            declaration["knowledge"]["ids"]
                .as_array()
                .is_some_and(|items| items.contains(id))
        }) {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(crate) fn validate_declaration(declaration: &Value, channel: &Value, kind: &str) -> Result<()> {
    if declaration.is_null() {
        return Ok(());
    }
    keys(
        declaration,
        &["conversations", "limits", "delegation", "knowledge"],
    )?;
    if let Some(conversations) = declaration.get("conversations") {
        let conversations = conversations.as_object().ok_or_else(invalid)?;
        for (selector, options) in conversations {
            let valid_selector = if kind == "generation" {
                selector == "generate"
            } else if let Some(target) = selector.strip_prefix("delegate:") {
                channel["delegation"]["targets"].get(target).is_some()
            } else {
                channel["configurations"].get(selector).is_some()
                    || (kind == "interactive" && selector == "main")
            };
            if !valid_selector {
                return Err(invalid());
            }
            keys(
                options,
                &["instructions", "model", "maxOutputTokens", "tools"],
            )?;
            if kind == "generation" && options.get("tools").is_some() {
                return Err(invalid());
            }
            if let Some(instructions) = options.get("instructions") {
                let instructions = instructions
                    .as_object()
                    .filter(|map| !map.is_empty())
                    .ok_or_else(invalid)?;
                for (id, preset) in instructions {
                    if id.is_empty() {
                        return Err(invalid());
                    }
                    keys(preset, &["label", "value"])?;
                    if preset.get("label").is_some_and(|v| !v.is_string())
                        || preset.get("value").and_then(Value::as_str).is_none()
                    {
                        return Err(invalid());
                    }
                }
            }
            if let Some(models) = options.get("model") {
                let models = models
                    .as_array()
                    .filter(|list| !list.is_empty())
                    .ok_or_else(invalid)?;
                string_values(models)?;
            }
            if let Some(tools) = options.get("tools") {
                string_values(tools.as_array().ok_or_else(invalid)?)?;
            }
            if let Some(range) = options.get("maxOutputTokens") {
                keys(range, &["min", "max"])?;
                let min = range["min"]
                    .as_u64()
                    .filter(|n| *n <= 9_007_199_254_740_991)
                    .ok_or_else(invalid)?;
                let max = range["max"]
                    .as_u64()
                    .filter(|n| *n <= 9_007_199_254_740_991)
                    .filter(|max| *max >= min)
                    .ok_or_else(invalid)?;
                if min == 0 || max == 0 {
                    return Err(invalid());
                }
            }
        }
    }
    if let Some(limits) = declaration.get("limits") {
        let limits = limits.as_object().ok_or_else(invalid)?;
        for (name, range) in limits {
            if ![
                "timeoutMs",
                "maxModelCalls",
                "maxToolCalls",
                "maxTransitions",
            ]
            .contains(&name.as_str())
            {
                return Err(invalid());
            }
            if (kind == "generation" && name != "timeoutMs")
                || (kind == "interactive" && name == "maxTransitions")
            {
                return Err(invalid());
            }
            keys(range, &["min", "max"])?;
            let min = range["min"]
                .as_u64()
                .filter(|n| *n <= 9_007_199_254_740_991)
                .ok_or_else(invalid)?;
            if range["max"]
                .as_u64()
                .filter(|n| *n <= 9_007_199_254_740_991)
                .is_none_or(|max| max < min)
                || (name != "maxGeneration" && min == 0)
            {
                return Err(invalid());
            }
        }
    }
    if let Some(delegation) = declaration.get("delegation") {
        if channel.get("delegation").is_none() {
            return Err(invalid());
        }
        keys(delegation, &["maxGeneration", "maxChildren", "targets"])?;
        for name in ["maxGeneration", "maxChildren"] {
            if let Some(range) = delegation.get(name) {
                keys(range, &["min", "max"])?;
                let min = range["min"]
                    .as_u64()
                    .filter(|n| *n <= 9_007_199_254_740_991)
                    .ok_or_else(invalid)?;
                if (name == "maxChildren" && min == 0)
                    || range["max"]
                        .as_u64()
                        .filter(|n| *n <= 9_007_199_254_740_991)
                        .is_none_or(|max| max < min)
                {
                    return Err(invalid());
                }
            }
        }
        if let Some(targets) = delegation.get("targets") {
            let targets = targets.as_array().ok_or_else(invalid)?;
            string_values(targets)?;
            if !targets.iter().all(|v| {
                channel["delegation"]["targets"]
                    .get(v.as_str().unwrap_or_default())
                    .is_some()
            }) {
                return Err(invalid());
            }
        }
    }
    if let Some(knowledge) = declaration.get("knowledge") {
        keys(knowledge, &["directory", "ids"])?;
        if !knowledge
            .get("directory")
            .and_then(Value::as_str)
            .is_some_and(|path| !path.is_empty())
        {
            return Err(invalid());
        }
    }
    Ok(())
}

pub(crate) fn validate_effective(
    declaration: &Value,
    config: &Value,
    providers: &Value,
) -> Result<()> {
    if let Some(conversations) = declaration.get("conversations").and_then(Value::as_object) {
        for (selector, options) in conversations {
            let role = if let Some(role) = config["configurations"].get(selector) {
                role
            } else if selector == "generate" && config["generate"].is_object() {
                &config["generate"]
            } else if let Some(target) = selector.strip_prefix("delegate:") {
                &config["delegation"]["targets"][target]
            } else {
                return Err(invalid());
            };
            if let Some(tools) = options.get("tools").and_then(Value::as_array) {
                let allowed = role
                    .get("tools")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_else(|| config["tools"].as_array().cloned().unwrap_or_default());
                if !tools.iter().all(|tool| {
                    allowed.contains(tool)
                        && config["tools"]
                            .as_array()
                            .is_some_and(|cap| cap.contains(tool))
                }) {
                    return Err(invalid());
                }
            }
            if let Some(models) = options.get("model").and_then(Value::as_array) {
                for model in models {
                    let (provider_id, model_id) = model
                        .as_str()
                        .and_then(|model| model.split_once('/'))
                        .ok_or_else(invalid)?;
                    let provider = providers
                        .as_array()
                        .and_then(|providers| {
                            providers
                                .iter()
                                .find(|provider| provider["id"] == provider_id)
                        })
                        .ok_or_else(invalid)?;
                    provider["models"]
                        .as_array()
                        .and_then(|models| models.iter().find(|model| model["id"] == model_id))
                        .ok_or_else(invalid)?;
                }
            }
            if options.get("model").is_none() && options.get("maxOutputTokens").is_some() {
                let range = &options["maxOutputTokens"];
                let model_options = options
                    .get("model")
                    .and_then(Value::as_array)
                    .cloned()
                    .unwrap_or_else(|| vec![role["model"].clone()]);
                for model in model_options {
                    let (provider_id, model_id) = model
                        .as_str()
                        .and_then(|model| model.split_once('/'))
                        .ok_or_else(invalid)?;
                    let catalog = providers
                        .as_array()
                        .and_then(|providers| {
                            providers
                                .iter()
                                .find(|provider| provider["id"] == provider_id)
                        })
                        .and_then(|provider| provider["models"].as_array())
                        .and_then(|models| models.iter().find(|model| model["id"] == model_id))
                        .ok_or_else(invalid)?;
                    let output = range["max"].as_u64().ok_or_else(invalid)?;
                    let headroom = role["context"]["headroomTokens"]
                        .as_u64()
                        .unwrap_or(config["limits"]["headroomTokens"].as_u64().unwrap_or(0));
                    if output > catalog["maxOutputTokens"].as_u64().unwrap_or(0)
                        || output.checked_add(headroom).is_none_or(|budget| {
                            budget > catalog["contextTokens"].as_u64().unwrap_or(0)
                        })
                    {
                        return Err(invalid());
                    }
                }
            }
        }
    }
    if let Some(limits) = declaration.get("limits").and_then(Value::as_object) {
        for (name, range) in limits {
            if range["max"]
                .as_u64()
                .is_none_or(|max| max > config["limits"][name].as_u64().unwrap_or(0))
            {
                return Err(invalid());
            }
        }
    }
    if let Some(delegation) = declaration.get("delegation") {
        if let Some(targets) = delegation.get("targets").and_then(Value::as_array) {
            if !targets.iter().all(|target| {
                config["delegation"]["targets"]
                    .get(target.as_str().unwrap_or_default())
                    .is_some()
            }) {
                return Err(invalid());
            }
        }
        for name in ["maxGeneration", "maxChildren"] {
            if delegation[name].is_object()
                && delegation[name]["max"]
                    .as_u64()
                    .is_none_or(|max| max > config["delegation"][name].as_u64().unwrap_or(0))
            {
                return Err(invalid());
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn public_options_strip_private_instruction_and_skill_data() {
        let declaration = json!({
            "conversations":{"main":{"instructions":{"review":{"label":"Review","value":"private prompt"}}}},
            "knowledge":{"directory":"/private/SKILLS","ids":["a/b"],"catalog":{"a/b":"private skill"}}
        });
        let options = options(&declaration);
        assert_eq!(
            options["conversations"]["main"]["instructions"]["review"],
            json!({"label":"Review"})
        );
        assert_eq!(options["knowledge"], json!(["a/b"]));
        assert!(!options.to_string().contains("private"));
    }

    #[test]
    fn values_are_atomic_exact_subsets_and_safe_integers() {
        let declaration = json!({
            "conversations":{"main":{"instructions":{"review":{"value":"private"}},"model":["p/m"],"maxOutputTokens":{"min":1,"max":20},"tools":["read"]}},
            "limits":{"timeoutMs":{"min":1000,"max":10000}},
            "knowledge":{"ids":["a/review"]}
        });
        let channel = json!({
            "configurations":{"main":{"model":"p/m","sampling":{"maxOutputTokens":20},"context":{"headroomTokens":0}}},
            "limits":{"headroomTokens":0},
            "sessionConfigurationProviders":[{"id":"p","models":[{"id":"m","maxOutputTokens":20,"contextTokens":128}]}]
        });
        assert!(validate_values(&declaration, &json!({"conversations":{"main":{"instructions":"review","model":"p/m","maxOutputTokens":20,"tools":["read"]}},"limits":{"timeoutMs":1000},"knowledge":["a/review"]}), &channel).is_ok());
        for unexposed in [
            json!({"limits":{}}),
            json!({"knowledge":[]}),
            json!({"conversations":{"main":{"tools":[]}}}),
        ] {
            assert!(validate_values(&json!({}), &unexposed, &json!({})).is_err());
        }
        for invalid in [
            json!({"unknown":true}),
            json!({"conversations":{"main":{"instructions":{}}}}),
            json!({"conversations":{"main":{"instructions":"private"}}}),
            json!({"conversations":{"main":{"tools":["read","read"]}}}),
            json!({"limits":{"timeoutMs":true}}),
            json!({"limits":{"timeoutMs":1.0}}),
            json!({"knowledge":["a"]}),
        ] {
            assert!(
                validate_values(&declaration, &invalid, &channel).is_err(),
                "{invalid}"
            );
        }
    }

    #[test]
    fn declaration_uses_real_configuration_names_and_checks_host_caps() {
        let role = json!({
            "model":"p/m",
            "sampling":{"maxOutputTokens":16},
            "tools":["read"],
            "context":{"headroomTokens":0}
        });
        let declaration = json!({
            "conversations":{"generate":{"instructions":{"empty":{"value":""}},"model":["p/m"],"maxOutputTokens":{"min":1,"max":16},"tools":["read"]}},
            "limits":{"maxModelCalls":{"min":1,"max":4}},
            "delegation":{"targets":["worker"]}
        });
        let workflow = json!({
            "tools":["read"],
            "configurations":{"generate":role},
            "limits":{"maxModelCalls":4,"maxToolCalls":4},
            "delegation":{"targets":{"worker":{}}}
        });
        assert!(validate_declaration(&declaration, &workflow, "workflow").is_ok());
        let providers =
            json!([{"id":"p","models":[{"id":"m","maxOutputTokens":16,"contextTokens":128}]}]);
        assert!(validate_effective(&declaration, &workflow, &providers).is_ok());
        let mut outside_host = declaration.clone();
        outside_host["limits"]["maxModelCalls"]["max"] = json!(5);
        assert!(validate_effective(&outside_host, &workflow, &providers).is_err());
        let mut outside_tools = declaration.clone();
        outside_tools["conversations"]["generate"]["tools"] = json!(["other"]);
        assert!(validate_effective(&outside_tools, &workflow, &providers).is_err());
        let mut bad_generation = declaration.clone();
        bad_generation["conversations"]["generate"]["tools"] = json!([]);
        assert!(validate_declaration(&bad_generation, &workflow, "generation").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn skill_scan_uses_full_relative_ids_and_skips_symlinks() {
        use std::os::unix::fs::symlink;
        let root = std::env::temp_dir().join(format!("solaris-skills-{}", uuid::Uuid::new_v4()));
        fs::create_dir_all(root.join("a/review")).unwrap();
        fs::create_dir_all(root.join("b/review")).unwrap();
        fs::write(root.join("a/review/SKILL.md"), "one").unwrap();
        fs::write(root.join("b/review/SKILL.md"), "two").unwrap();
        symlink(root.join("a"), root.join("linked")).unwrap();
        symlink(root.join("a/review/SKILL.md"), root.join("SKILL.md")).unwrap();
        let mut declaration = json!({"knowledge":{"directory":root,"ids":["b/review"]}});
        freeze_skills(&mut declaration).unwrap();
        assert_eq!(
            declaration["knowledge"]["catalog"],
            json!({"b/review":"two"})
        );
        fs::remove_dir_all(root).unwrap();
    }
}
