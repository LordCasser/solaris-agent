//! 每 channel 的全局实现标识:部署声明冻结面的 canonical JSON sha256。
//!
//! availableHash 在装配期对每个 channel 算一次,输入集是该 channel 声明冻结面
//! 中**实际执行与恢复** session 的部分——kind、声明指令、解析后的目录模型身份
//! (provider id + 目录条目)、**声明**工具名的三态、采样声明(输出 token
//! 上限)、影响恢复的上限子集(`maxModelCalls`/`maxToolCalls`:恢复续行的轮次与
//! 调查按原事实对新部署的上限重查)、每个 workflow/loop 命名配置的同形声明、
//! 委派目标与 loop 间隔。工具名取部署声明:interactive 是 `channel.tools`,
//! 配置与委派目标是各自的 `tools`,后者保留三种状态——省略(`null`,继承可
//! 继承面)、显式空集合(`[]`,没有用户工具)与排序去重的名单。省略与显式空是
//! 两种部署声明,哈希必须分开;interactive 的省略仍由 channel 自身归一为"没有
//! 用户工具",不进入这三态。两种入口都不取解析后的可调用面,
//! 因此 MCP 刷新不能移动该标识。generation 与 loop 没有 channel 级用户工具。其余一切不入
//! 哈希:provider 的传输声明(baseUrl/auth)、凭证、回调、其他 channel 的声明
//! 面,以及公开配置面 `configuration`——后者是创建时冻结给调用方做选择的公开
//! 快照(D1),不改变执行或恢复语义,rebind 重置的也只是显式层而不是它。无关
//! channel 或无关装配变化因此永远不可能把一个 session 判成不兼容
//! (根合同「Session 实现依赖和显式重绑定」)。
//!
//! 序列化取 canonical JSON:`serde_json` 的对象键按字典序输出(紧凑、无空白),
//! 同一声明跨重启逐字节稳定;哈希值只在本语言声明面内比较,不承诺与其他语言
//! 对同一声明的哈希逐字节相同——各语言的声明表达本身遵循各自惯例。

use std::collections::BTreeMap;

use serde_json::{json, Value};
use sha2::{Digest, Sha256};

use super::agent_server::Binding;
use crate::definitions::WorkflowConfiguration;

/// 一个 channel 的声明执行面,按 canonical JSON 可序列化的数据。
pub(crate) fn descriptor(binding: &Binding) -> Value {
    let channel = &binding.channel;
    match channel {
        crate::definitions::Channel::Generation(channel) => json!({
            "kind": channel.kind(),
            "instructions": channel.instructions,
            "model": model_identity(&binding.provider, &binding.model_entry),
            "sampling": sampling(channel.max_output_tokens),
        }),
        crate::definitions::Channel::Interactive(channel) => {
            let mut descriptor = json!({
                "kind": channel.kind(),
                "instructions": channel.instructions,
                "model": model_identity(&binding.provider, &binding.model_entry),
                "sampling": sampling(channel.max_output_tokens),
                "limits": recovery_limits(None, channel.max_tool_calls),
                // interactive 的省略由 channel 自身归一为"没有用户工具",
                // 不进入 conversation 的声明三态。
                "tools": declared_tools(Some(channel.tools.as_deref().unwrap_or(&[]))),
            });
            if let Some(delegation) = &binding.delegation {
                descriptor["delegation"] = delegation_descriptor(delegation);
            }
            descriptor
        }
        crate::definitions::Channel::Workflow(channel) => {
            let mut descriptor = json!({
                "kind": channel.kind(),
                "limits": recovery_limits(channel.max_model_calls, channel.max_tool_calls),
                "configurations": configurations(&binding.configurations),
            });
            if let Some(delegation) = &binding.delegation {
                descriptor["delegation"] = delegation_descriptor(delegation);
            }
            descriptor
        }
        crate::definitions::Channel::Loop(channel) => {
            let mut descriptor = json!({
                "kind": channel.kind(),
                "limits": recovery_limits(channel.max_model_calls, channel.max_tool_calls),
                "configurations": configurations(&binding.configurations),
                "intervalMs": channel.interval_ms,
            });
            if let Some(delegation) = &binding.delegation {
                descriptor["delegation"] = delegation_descriptor(delegation);
            }
            descriptor
        }
    }
}

/// 一个 channel 的稳定 sha256:descriptor 的 canonical JSON 形式。
pub(crate) fn hash(binding: &Binding) -> String {
    let canonical = serde_json::to_string(&descriptor(binding)).expect("descriptor is JSON data");
    let digest = Sha256::digest(canonical.as_bytes());
    let mut hex = String::with_capacity(digest.len() * 2);
    for byte in digest {
        hex.push_str(&format!("{byte:02x}"));
    }
    hex
}

/// 解析后的目录身份:请求冻结的 provider id 与目录条目。
fn model_identity(provider: &Value, entry: &Value) -> Value {
    json!({"provider": provider["id"], "entry": entry})
}

/// 一个采样声明:本语言的执行采样只有输出 token 上限,缺省不携带。
fn sampling(max_output_tokens: Option<u64>) -> Value {
    match max_output_tokens {
        Some(max_output_tokens) => json!({"maxOutputTokens": max_output_tokens}),
        None => json!({}),
    }
}

/// 恢复查查的上限子集:只有声明了至少一项才携带该段。
///
/// `timeoutMs`（workflow 与 loop 的声明一样）/`maxQueuedInputs` 只在输入接纳时生效,`maxConcurrentTools` 创建
/// 即随 session 快照固化——改变其中任何一个都无法改变既有 session 的执行或
/// 恢复方式,所以不入哈希。
fn recovery_limits(max_model_calls: Option<u64>, max_tool_calls: Option<u64>) -> Value {
    let mut limits = serde_json::Map::new();
    if let Some(max_model_calls) = max_model_calls {
        limits.insert("maxModelCalls".into(), json!(max_model_calls));
    }
    if let Some(max_tool_calls) = max_tool_calls {
        limits.insert("maxToolCalls".into(), json!(max_tool_calls));
    }
    Value::Object(limits)
}

/// 一个 workflow/loop 命名配置的执行相关声明。
///
/// 工具名与 interactive 的 `channel.tools` 同一口径:取声明本身,排序去重,
/// 并把 conversation 声明的三态带进描述符。
///
/// 省略表示继承可继承面,与显式空集合("没有用户工具")是两种部署声明,因此
/// `null` 与 `[]` 不共享哈希;注册面刷新只换解析面,三种声明都不移动部署标识。
fn configuration(configuration: &WorkflowConfiguration) -> Value {
    let mut descriptor = json!({
        "instructions": configuration.instructions,
        "model": configuration.model,
        "sampling": sampling(configuration.max_output_tokens),
        "tools": declared_tools(configuration.tools.as_deref()),
    });
    if let Some(end) = &configuration.end {
        descriptor["end"] = end.clone();
    }
    descriptor
}

/// conversation 的声明工具名:省略 `null`、显式空集合 `[]`、名单排序去重。
///
/// 部署标识取这份声明,不取可调用面:省略继承的名单随注册面变化,而声明本身
/// (`None`)不移动哈希;显式空集合与显式名单同样只按声明比较。
fn declared_tools(tools: Option<&[String]>) -> Value {
    let Some(tools) = tools else {
        return Value::Null;
    };
    let mut names: Vec<&str> = tools.iter().map(String::as_str).collect();
    names.sort_unstable();
    names.dedup();
    json!(names)
}

/// 命名配置绑定:键是配置名(装配已保证唯一),字典序输出。
fn configurations(resolved: &[crate::session::ResolvedConfiguration]) -> Value {
    let configurations: BTreeMap<&str, Value> = resolved
        .iter()
        .map(|resolved| {
            (
                resolved.configuration.name.as_str(),
                configuration(&resolved.configuration),
            )
        })
        .collect();
    json!(configurations)
}

/// 委派目标的已解析对话与递归上限:各 target 与命名配置同形,
/// 因此 target 的 `tools` 声明同样保留省略/显式空/名单三态。
fn delegation_descriptor(delegation: &crate::session::DelegationBinding) -> Value {
    let targets: BTreeMap<&str, Value> = delegation
        .targets
        .iter()
        .map(|target| {
            (
                target.configuration.name.as_str(),
                configuration(&target.configuration),
            )
        })
        .collect();
    json!({
        "targets": targets,
        "maxGeneration": delegation.max_generation,
        "maxChildren": delegation.max_children,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use futures_util::future::BoxFuture;
    use serde_json::{json, Value};

    use super::{descriptor, hash};
    use crate::definitions::{
        define_generation_channel, define_loop_channel, define_workflow_channel, Channel,
        GenerationChannel, InteractiveChannel, LoopChannel, Replay, ToolDefinition,
        WorkflowChannel, WorkflowConfiguration,
    };
    use crate::server::agent_server::Binding;

    fn provider() -> Value {
        json!({
            "id": "prov",
            "type": "chat-completions",
            "baseUrl": "https://example.invalid/v1",
            "auth": {"scheme": "bearer", "credentialRef": "key"},
            "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 512}],
        })
    }

    fn binding(channel: Channel) -> Binding {
        Binding {
            available_hash: String::new(),
            provider: provider(),
            model_entry: provider()["models"][0].clone(),
            tools: Vec::new(),
            configurations: Vec::new(),
            delegation: None,
            channel,
        }
    }

    fn tool(name: &str) -> Arc<ToolDefinition> {
        Arc::new(ToolDefinition {
            name: name.into(),
            description: "probe".into(),
            parameters: json!({"type": "object"}),
            parse: None,
            execute: Arc::new(
                |_value: Value| -> BoxFuture<'static, crate::errors::Result<Value>> {
                    Box::pin(async { Ok(json!({})) })
                },
            ),
            to_model: None,
            sources: Vec::new(),
            replay: Replay::Unsafe,
        })
    }

    fn configuration(name: &str) -> WorkflowConfiguration {
        WorkflowConfiguration {
            name: name.into(),
            model: "prov/text".into(),
            instructions: "Investigate.".into(),
            ..Default::default()
        }
    }

    fn callbacks() -> (crate::definitions::Initial, crate::definitions::Advance) {
        let initial: crate::definitions::Initial = Arc::new(|content: &str| Ok(json!(content)));
        let advance: crate::definitions::Advance =
            Arc::new(|_state: Value, _context: crate::WorkflowContext| Box::pin(async { Ok(()) }));
        (initial, advance)
    }

    fn workflow_channel(name: &str) -> Channel {
        let (initial, advance) = callbacks();
        Channel::Workflow(WorkflowChannel {
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: name.into(),
            version: "1".into(),
            configurations: vec![configuration("main")],
            max_model_calls: Some(8),
            max_tool_calls: None,
            max_concurrent_tools: None,
            progress: None,
            initial,
            advance,
            read_output: None,
            delegation: None,
            timeout_ms: None,
        })
    }

    fn loop_channel() -> Channel {
        let (initial, advance) = callbacks();
        Channel::Loop(LoopChannel {
            configuration: None,
            configuration_declaration: Default::default(),
            knowledge: Default::default(),
            name: "tick".into(),
            version: "1".into(),
            interval_ms: 3_600_000,
            configurations: vec![configuration("round")],
            timeout_ms: None,
            max_model_calls: None,
            max_tool_calls: Some(4),
            max_concurrent_tools: None,
            progress: None,
            initial,
            advance,
            read_output: None,
            delegation: None,
        })
    }

    #[test]
    fn the_hash_is_stable_hex_of_the_canonical_descriptor() {
        let generation = || {
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer.".into(),
                ..Default::default()
            })
            .unwrap()
            .into()
        };
        let first = hash(&binding(generation()));
        assert_eq!(first.len(), 64);
        assert_eq!(hash(&binding(generation())), first);
        // 输入集随声明变化:改指令即得不同哈希。
        let changed = || {
            define_generation_channel(GenerationChannel {
                name: "gen".into(),
                version: "1".into(),
                model: "prov/text".into(),
                instructions: "Answer v2.".into(),
                ..Default::default()
            })
            .unwrap()
            .into()
        };
        assert_ne!(hash(&binding(changed())), first);
    }

    #[test]
    fn the_descriptor_carries_only_execution_relevant_facts() {
        // generation:kind、指令、目录身份与采样;无恢复上限可携带。
        let generation = define_generation_channel(GenerationChannel {
            name: "gen".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Answer.".into(),
            max_output_tokens: Some(256),
            ..Default::default()
        })
        .unwrap();
        let descriptor = descriptor(&binding(generation.clone().into()));
        assert_eq!(
            descriptor,
            json!({
                "kind": "generation",
                "instructions": "Answer.",
                "model": {"provider": "prov", "entry": provider()["models"][0]},
                "sampling": {"maxOutputTokens": 256},
            })
        );
        // generation 没有可声明的恢复上限,limits 段整体缺席。
        assert!(descriptor.get("limits").is_none());
        // provider 的传输声明不入哈希输入:descriptor 只携带目录身份。
        assert!(descriptor["model"]["entry"].get("contextTokens").is_some());
    }

    #[test]
    fn interactive_sorts_tools_and_keeps_declared_recovery_limits() {
        let interactive = InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat.".into(),
            max_tool_calls: Some(6),
            tools: Some(vec!["beta".into(), "alpha".into()]),
            ..Default::default()
        };
        let mut bound = binding(Channel::Interactive(interactive.clone()));
        // 可调用面与声明不一致:哈希只读 channel.tools。
        bound.tools = vec![tool("resolved-only")];
        let descriptor = descriptor(&bound);
        assert_eq!(descriptor["tools"], json!(["alpha", "beta"]));
        assert_eq!(descriptor["limits"], json!({"maxToolCalls": 6}));
        assert!(descriptor.get("delegation").is_none());
        let base = hash(&bound);
        let reversed = InteractiveChannel {
            tools: Some(vec!["alpha".into(), "beta".into()]),
            ..interactive.clone()
        };
        let duplicated = InteractiveChannel {
            tools: Some(vec!["beta".into(), "alpha".into(), "beta".into()]),
            ..interactive.clone()
        };
        let narrowed = InteractiveChannel {
            tools: Some(vec!["alpha".into()]),
            ..interactive
        };
        assert_eq!(hash(&binding(Channel::Interactive(reversed))), base);
        assert_eq!(hash(&binding(Channel::Interactive(duplicated))), base);
        assert_ne!(hash(&binding(Channel::Interactive(narrowed))), base);
    }

    #[test]
    fn a_conversation_declaration_keeps_omitted_empty_and_named_apart() {
        let face = |configuration: WorkflowConfiguration| crate::session::ResolvedConfiguration {
            configuration,
            provider: provider(),
            model_entry: provider()["models"][0].clone(),
            tools: Vec::new(),
        };
        let mut bound = binding(workflow_channel("flow"));
        bound.configurations = vec![face(configuration("main"))];
        assert_eq!(
            descriptor(&bound)["configurations"]["main"]["tools"],
            Value::Null
        );
        let omitted = hash(&bound);

        // 显式空集合与省略是不同的部署声明,即使解析面都是"没有用户工具"。
        bound.configurations = vec![face(WorkflowConfiguration {
            tools: Some(Vec::new()),
            ..configuration("main")
        })];
        assert_eq!(
            descriptor(&bound)["configurations"]["main"]["tools"],
            json!([])
        );
        let empty = hash(&bound);

        bound.configurations = vec![face(WorkflowConfiguration {
            tools: Some(vec!["beta".into(), "alpha".into(), "beta".into()]),
            ..configuration("main")
        })];
        assert_eq!(
            descriptor(&bound)["configurations"]["main"]["tools"],
            json!(["alpha", "beta"])
        );
        let named = hash(&bound);

        assert_ne!(omitted, empty);
        assert_ne!(omitted, named);
        assert_ne!(empty, named);
        // 声明不变时解析面不参与:换掉可调用面不移动名单声明的哈希。
        bound.configurations[0].tools = vec![tool("resolved-only")];
        assert_eq!(hash(&bound), named);

        // interactive 的省略由 channel 自身归一为"没有用户工具",不进入三态。
        let interactive = binding(Channel::Interactive(InteractiveChannel {
            name: "chat".into(),
            version: "1".into(),
            model: "prov/text".into(),
            instructions: "Chat.".into(),
            ..Default::default()
        }));
        assert_eq!(descriptor(&interactive)["tools"], json!([]));
    }

    #[test]
    fn flow_kinds_carry_configurations_limits_and_interval() {
        // workflow:恢复上限子集只携带已声明的 maxModelCalls。
        let workflow = define_workflow_channel(match workflow_channel("flow") {
            Channel::Workflow(channel) => channel,
            _ => unreachable!(),
        })
        .unwrap();
        assert_eq!(
            descriptor(&binding(Channel::Workflow(workflow)))["limits"],
            json!({"maxModelCalls": 8})
        );
        // loop:同一子集与 intervalMs;配置的 end 缺省不携带。
        let looped = define_loop_channel(match loop_channel() {
            Channel::Loop(channel) => channel,
            _ => unreachable!(),
        })
        .unwrap();
        let descriptor = descriptor(&binding(Channel::Loop(looped)));
        assert_eq!(descriptor["limits"], json!({"maxToolCalls": 4}));
        assert_eq!(descriptor["intervalMs"], 3_600_000);
        assert!(descriptor["configurations"]["round"].get("end").is_none());
        // generation/loop 没有 channel 级用户工具。
        assert!(descriptor.get("tools").is_none());
    }

    #[test]
    fn flow_and_delegation_hash_declared_tool_names_not_the_resolved_face() {
        let mut declared = configuration("main");
        declared.tools = Some(vec!["zeta".into(), "alpha".into(), "zeta".into()]);
        declared.end = Some(json!({"type": "object"}));
        let face = |configuration: WorkflowConfiguration| crate::session::ResolvedConfiguration {
            configuration,
            provider: provider(),
            model_entry: provider()["models"][0].clone(),
            tools: vec![tool("resolved-only")],
        };
        let mut bound = binding(workflow_channel("flow"));
        bound.configurations = vec![face(declared)];
        let mut child = configuration("child");
        child.tools = Some(vec!["child-b".into(), "child-a".into(), "child-b".into()]);
        bound.delegation = Some(crate::session::DelegationBinding {
            max_generation: 2,
            max_children: 4,
            targets: vec![face(child)],
        });
        let described = descriptor(&bound);
        assert_eq!(
            described["configurations"]["main"]["tools"],
            json!(["alpha", "zeta"])
        );
        assert_eq!(
            described["delegation"]["targets"]["child"]["tools"],
            json!(["child-a", "child-b"])
        );
        let base = hash(&bound);
        bound.configurations[0].tools = vec![tool("other-face")];
        bound.delegation.as_mut().unwrap().targets[0].tools = vec![tool("other-face")];
        assert_eq!(hash(&bound), base);
        bound.configurations[0].configuration.tools = Some(vec!["alpha".into()]);
        assert_ne!(hash(&bound), base);

        let mut looped = binding(loop_channel());
        let mut round = configuration("round");
        round.tools = Some(vec!["beta".into(), "alpha".into()]);
        looped.configurations = vec![face(round)];
        let described = descriptor(&looped);
        assert!(described.get("tools").is_none());
        assert_eq!(
            described["configurations"]["round"]["tools"],
            json!(["alpha", "beta"])
        );
        let base = hash(&looped);
        looped.configurations[0].tools.clear();
        assert_eq!(hash(&looped), base);
        looped.configurations[0].configuration.tools = Some(vec!["alpha".into()]);
        assert_ne!(hash(&looped), base);
    }
}
