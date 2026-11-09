//! 一次提交的冻结逻辑请求。
//!
//! 记录就是重试身份:同一 request 的所有 attempt 复用这份 payload,不重取
//! 时间、不重读目录。采样身份由调用方给出:channel 级声明(generation/
//! interactive)或 workflow 的命名配置。

use serde_json::{Value, json};

use crate::llm::chat_completions::estimate_input_tokens;
use crate::util::{clone, new_ref, now};

/// 一次请求的采样身份:模型键、声明的输出上限与目录绑定。
///
/// `entry` 是 provider 目录里的模型条目,`provider` 是该配置所属的 provider
/// 声明:workflow 的每条调查与直接请求按自己的配置解析,不沿用 channel 级。
#[derive(Clone, Copy)]
pub(crate) struct Sampling<'a> {
    pub model: &'a str,
    pub max_output_tokens: Option<u64>,
    pub entry: &'a Value,
    pub provider: &'a Value,
}

/// 一次采样冻结进请求的执行归属。
///
/// 三个字段是三条不同的轴,都由执行层按实际调用点给出:记录本身不推断执行类,
/// 也不从会话现状反查归属。
#[derive(Clone)]
pub(crate) struct Attribution {
    /// 哪类执行发起本次采样:`interactive-turn`/`investigation`/`generation`/
    /// `loop-round`,委派后代 conversation 里为 `child-<kind>`。
    pub(crate) origin: String,
    /// 本次采样的角色:主回答、一次问答或阻塞压缩摘要(见 [`Purpose`])。
    pub(crate) purpose: Purpose,
    /// 发起该请求的业务输入:`submissionId` 必有,采样在某条 conversation 内进行
    /// 时附带该对话的 `turnId` 与 `conversationKey`。
    pub(crate) owner: Value,
}

/// 一次采样的角色。
///
/// 与执行归属(`origin`)正交:摘要继承原回答的 origin 与 owner,只改变采样角色。
#[derive(Clone, Copy)]
pub(crate) enum Purpose {
    /// 主回答采样:输入自身的一次闭环、interactive/workflow/child 的每个模型轮次。
    Answer,
    /// `conversation_message` 的一次问答采样。
    Ask,
    /// conversation 在 answer 派发前阻塞生成的压缩摘要,不开放工具。
    Summary,
}

impl Purpose {
    fn as_str(self) -> &'static str {
        match self {
            Self::Answer => "answer",
            Self::Ask => "ask",
            Self::Summary => "summary",
        }
    }
}

/// 冻结请求记录,返回唯一引用与记录值。
///
/// 声明的采样上限不会抬高模型自身输出上限:请求取两者较小值。`specs` 非空
/// 时冻结为本次请求的有效工具 schema:模型不能执行它从未收到的工具。
/// `attribution` 冻结本次采样的执行归属(见 [`Attribution`])。
pub(crate) fn build_request(
    sampling: Sampling<'_>,
    messages: &[Value],
    specs: &[Value],
    attribution: Attribution,
) -> (String, Value) {
    let model_limit = sampling.entry["maxOutputTokens"]
        .as_u64()
        .unwrap_or_default();
    let max_output = match sampling.max_output_tokens {
        Some(declared) => declared.min(model_limit),
        None => model_limit,
    };
    let wire_model = sampling
        .entry
        .get("wireModelId")
        .and_then(Value::as_str)
        .unwrap_or_else(|| sampling.entry["id"].as_str().unwrap_or_default());
    let mut record = json!({
        "model": sampling.model,
        "wireModel": wire_model,
        "maxOutputTokens": max_output,
        "origin": attribution.origin,
        "purpose": attribution.purpose.as_str(),
        "owner": attribution.owner,
        "messages": clone(&Value::Array(messages.to_vec())),
        "frozenAt": now(),
    });
    if !specs.is_empty() {
        record["tools"] = clone(&Value::Array(specs.to_vec()));
    }
    record["contextBudget"] = json!({
        "contextTokens": sampling.entry.get("contextTokens").cloned().unwrap_or(Value::Null),
        "estimatedInputTokens": estimate_input_tokens(&record),
        "reservedOutputTokens": max_output,
        "headroomTokens": 0,
    });
    (new_ref(), record)
}

/// A replacement is a new frozen payload under the original model binding.
/// Pure marker revisions do not call this; legacy requests stay without a basis.
pub(crate) fn reestimate_budget(request: &mut Value) {
    if request.get("contextBudget").is_some() {
        let estimate = estimate_input_tokens(request);
        request["contextBudget"]["estimatedInputTokens"] = json!(estimate);
    }
}

#[cfg(test)]
mod tests {
    use super::{Attribution, Purpose, Sampling, build_request, reestimate_budget};
    use crate::llm::chat_completions::estimate_input_tokens;
    use serde_json::json;

    /// 一份固定的执行归属:本文件只验字段落盘,取值口径由执行层决定。
    fn attribution() -> Attribution {
        Attribution {
            origin: "generation".into(),
            purpose: Purpose::Answer,
            owner: json!({"submissionId": "r1"}),
        }
    }

    #[test]
    fn budget_freezes_actual_wire_estimate_and_original_binding_independently() {
        for window in [None, Some(9000)] {
            for declared in [None, Some(128), Some(1024)] {
                let mut entry = json!({"id":"text", "wireModelId":"wire", "maxOutputTokens":512});
                if let Some(window) = window {
                    entry["contextTokens"] = json!(window);
                }
                let provider = json!({"id":"prov"});
                let mut messages = vec![json!({"role":"user","content":"汉字🙂"})];
                let mut specs = vec![
                    json!({"name":"lookup","description":"查找","parameters":{"type":"object"}}),
                ];
                let (_, mut request) = build_request(
                    Sampling {
                        model: "prov/text",
                        max_output_tokens: declared,
                        entry: &entry,
                        provider: &provider,
                    },
                    &messages,
                    &specs,
                    attribution(),
                );
                let basis = request["contextBudget"].clone();
                assert_eq!(
                    basis,
                    json!({"contextTokens":window, "estimatedInputTokens":estimate_input_tokens(&request),
                    "reservedOutputTokens":declared.unwrap_or(512).min(512), "headroomTokens":0})
                );
                entry["contextTokens"] = json!(1);
                messages[0]["content"] = json!("changed");
                specs.clear();
                assert_eq!(request["contextBudget"], basis);
                let mut marker = request.clone();
                marker["compactionAttempted"] = json!(true);
                assert_eq!(marker["contextBudget"], basis);
                request["messages"] = json!([{"role":"user","content":"short"}]);
                reestimate_budget(&mut request);
                assert_eq!(
                    request["contextBudget"]["estimatedInputTokens"],
                    estimate_input_tokens(&request)
                );
                for key in ["contextTokens", "reservedOutputTokens", "headroomTokens"] {
                    assert_eq!(request["contextBudget"][key], basis[key]);
                }
            }
        }
        let mut legacy = json!({"messages":[]});
        reestimate_budget(&mut legacy);
        assert!(legacy.get("contextBudget").is_none());
    }

    #[test]
    fn the_request_never_exceeds_the_declared_output_limit() {
        let entry = json!({"id": "text", "maxOutputTokens": 512});
        let provider = json!({"id": "prov"});
        let sampling = Sampling {
            model: "prov/text",
            max_output_tokens: Some(128),
            entry: &entry,
            provider: &provider,
        };
        let (_, request) = build_request(sampling, &[], &[], attribution());
        assert_eq!(request["maxOutputTokens"], 128);
        assert_eq!(request["wireModel"], "text");
        assert_eq!(request["model"], "prov/text");
        assert!(request.get("tools").is_none(), "无工具请求不冻结 tools");
        let specs = vec![json!({"name": "echo", "parameters": {"type": "object"}})];
        let (_, with_tools) = build_request(sampling, &[], &specs, attribution());
        assert_eq!(with_tools["tools"].as_array().unwrap().len(), 1);
        let unlimited = Sampling {
            max_output_tokens: None,
            ..sampling
        };
        assert_eq!(
            build_request(unlimited, &[], &[], attribution()).1["maxOutputTokens"],
            512
        );
    }

    #[test]
    fn the_request_freezes_its_execution_attribution() {
        let entry = json!({"id": "text", "maxOutputTokens": 512});
        let provider = json!({"id": "prov"});
        let sampling = Sampling {
            model: "prov/text",
            max_output_tokens: None,
            entry: &entry,
            provider: &provider,
        };
        // 三条轴各自原样落盘:记录不推断执行类,也不改写 owner 的形状。
        for (origin, purpose, owner) in [
            ("generation", Purpose::Answer, json!({"submissionId": "r1"})),
            ("ask", Purpose::Ask, json!({"submissionId": "r1"})),
            (
                "child-interactive",
                Purpose::Answer,
                json!({"submissionId": "r1", "turnId": "t1", "conversationKey": "conversation:child:t1:a"}),
            ),
        ] {
            let (_, request) = build_request(
                sampling,
                &[],
                &[],
                Attribution {
                    origin: origin.into(),
                    purpose,
                    owner: owner.clone(),
                },
            );
            assert_eq!(request["origin"], origin);
            assert_eq!(request["purpose"], purpose.as_str());
            assert_eq!(request["owner"], owner);
        }
    }
}
