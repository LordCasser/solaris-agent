//! 一次提交的冻结逻辑请求。
//!
//! 记录就是重试身份:同一 request 的所有 attempt 复用这份 payload,不重取
//! 时间、不重读目录。采样身份由调用方给出:channel 级声明(generation/
//! interactive)或 workflow 的命名配置。

use std::borrow::Cow;
use std::collections::{BTreeMap, HashSet};

use serde_json::{Value, json};

use crate::definitions::provider::model_binding_hash;
use crate::errors::{Error, Result};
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
/// 与执行归属(`origin`)正交:摘要与召回合成继承原回答的 origin 与 owner,只改变采样角色。
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum Purpose {
    /// 主回答采样:输入自身的一次闭环、interactive/workflow/child 的每个模型轮次。
    Answer,
    /// `conversation_message` 的一次问答采样。
    Ask,
    /// conversation 在 answer 派发前阻塞生成的压缩摘要,不开放工具。
    Summary,
    /// 宿主显式启用后,对已压缩历史候选执行的一次无工具辅助合成。
    Recall,
}

impl Purpose {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Answer => "answer",
            Self::Ask => "ask",
            Self::Summary => "summary",
            Self::Recall => "recall",
        }
    }
}

/// 随 `purpose = "recall"` 请求持久化的单条候选消息定位(包含未被模型引用的候选)。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecallCandidateLocator {
    pub(crate) reference: String,
    pub(crate) message_id: String,
    pub(crate) role: String,
    pub(crate) index: usize,
    pub(crate) call_ref: Option<String>,
    pub(crate) response_ref: Option<String>,
}

impl RecallCandidateLocator {
    pub(crate) fn to_value(&self) -> Value {
        let mut obj = json!({
            "ref": self.reference,
            "messageId": self.message_id,
            "role": self.role,
            "index": self.index,
        });
        if let Some(call_ref) = &self.call_ref {
            obj["callRef"] = json!(call_ref);
        }
        if let Some(response_ref) = &self.response_ref {
            obj["responseRef"] = json!(response_ref);
        }
        obj
    }
}

/// `partial` 召回查询结果携带的续查游标。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecallNext {
    pub(crate) query: String,
    pub(crate) cursor: String,
}

impl RecallNext {
    pub(crate) fn to_value(&self) -> Value {
        json!({
            "query": self.query,
            "cursor": self.cursor,
        })
    }
}

/// `purpose = "recall"` 请求到原 ToolCall、原 answer、预算上限及全部实际候选的内部关联。
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RecallRequestLink {
    pub(crate) call_ref: String,
    pub(crate) answer_ref: String,
    pub(crate) query: String,
    pub(crate) cursor: Option<String>,
    pub(crate) status: String,
    pub(crate) next: Option<RecallNext>,
    pub(crate) cap: usize,
    pub(crate) candidates: Vec<RecallCandidateLocator>,
}

impl RecallRequestLink {
    pub(crate) fn to_value(&self) -> Value {
        let mut obj = json!({
            "callRef": self.call_ref,
            "answerRef": self.answer_ref,
            "query": self.query,
            "status": self.status,
            "next": self.next.as_ref().map(RecallNext::to_value).unwrap_or(Value::Null),
            "cap": self.cap,
            "candidates": self.candidates.iter().map(RecallCandidateLocator::to_value).collect::<Vec<_>>(),
        });
        if let Some(cursor) = &self.cursor {
            obj["cursor"] = json!(cursor);
        }
        obj
    }
}

const RECALL_LINK_KEYS: [&str; 8] = [
    "callRef",
    "answerRef",
    "query",
    "cursor",
    "status",
    "next",
    "cap",
    "candidates",
];
const RECALL_CANDIDATE_KEYS: [&str; 6] = [
    "ref",
    "messageId",
    "role",
    "index",
    "callRef",
    "responseRef",
];

fn corrupt_recall_link() -> Error {
    Error::new("corrupt-session", 503)
}

fn safe_nonneg_int(value: &Value) -> Option<u64> {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    if let Some(n) = value.as_u64() {
        return (n <= MAX_SAFE_INTEGER).then_some(n);
    }
    let float = value.as_f64()?;
    if !float.is_finite() || float < 0.0 || float.fract() != 0.0 {
        return None;
    }
    let n = float as u64;
    (n as f64 == float && n <= MAX_SAFE_INTEGER).then_some(n)
}

/// 严格校验 `purpose = "recall"` 请求上的 `recallFor` 关联及其全部候选定位集合。
pub(crate) fn parse_recall_link(value: &Value) -> Result<RecallRequestLink> {
    let obj = value.as_object().ok_or_else(corrupt_recall_link)?;
    if !obj
        .keys()
        .all(|key| RECALL_LINK_KEYS.contains(&key.as_str()))
    {
        return Err(corrupt_recall_link());
    }
    let call_ref = nonempty(obj.get("callRef"))
        .ok_or_else(corrupt_recall_link)?
        .to_owned();
    let answer_ref = nonempty(obj.get("answerRef"))
        .ok_or_else(corrupt_recall_link)?
        .to_owned();
    let query = nonempty(obj.get("query"))
        .ok_or_else(corrupt_recall_link)?
        .to_owned();
    let cursor = match obj.get("cursor") {
        None => None,
        Some(val) => Some(
            nonempty(Some(val))
                .ok_or_else(corrupt_recall_link)?
                .to_owned(),
        ),
    };
    let status = obj
        .get("status")
        .and_then(Value::as_str)
        .filter(|s| matches!(*s, "matches" | "partial"))
        .ok_or_else(corrupt_recall_link)?
        .to_owned();
    let next = match (status.as_str(), obj.get("next")) {
        ("partial", Some(Value::Object(next_obj))) => {
            if next_obj.len() != 2
                || !next_obj.contains_key("query")
                || !next_obj.contains_key("cursor")
            {
                return Err(corrupt_recall_link());
            }
            Some(RecallNext {
                query: nonempty(next_obj.get("query"))
                    .ok_or_else(corrupt_recall_link)?
                    .to_owned(),
                cursor: nonempty(next_obj.get("cursor"))
                    .ok_or_else(corrupt_recall_link)?
                    .to_owned(),
            })
        }
        ("matches", Some(Value::Null)) => None,
        _ => return Err(corrupt_recall_link()),
    };
    let cap_u64 = obj
        .get("cap")
        .and_then(safe_nonneg_int)
        .filter(|n| *n >= 1)
        .ok_or_else(corrupt_recall_link)?;
    let cap = usize::try_from(cap_u64).map_err(|_| corrupt_recall_link())?;
    let raw_candidates = obj
        .get("candidates")
        .and_then(Value::as_array)
        .filter(|arr| !arr.is_empty())
        .ok_or_else(corrupt_recall_link)?;
    let mut seen_refs = HashSet::with_capacity(raw_candidates.len());
    let mut candidates = Vec::with_capacity(raw_candidates.len());
    for item in raw_candidates {
        let item_obj = item.as_object().ok_or_else(corrupt_recall_link)?;
        if !item_obj
            .keys()
            .all(|key| RECALL_CANDIDATE_KEYS.contains(&key.as_str()))
        {
            return Err(corrupt_recall_link());
        }
        let reference = nonempty(item_obj.get("ref"))
            .ok_or_else(corrupt_recall_link)?
            .to_owned();
        if !seen_refs.insert(reference.clone()) {
            return Err(corrupt_recall_link());
        }
        let message_id = nonempty(item_obj.get("messageId"))
            .ok_or_else(corrupt_recall_link)?
            .to_owned();
        let role = item_obj
            .get("role")
            .and_then(Value::as_str)
            .filter(|r| matches!(*r, "assistant" | "tool"))
            .ok_or_else(corrupt_recall_link)?
            .to_owned();
        let index_u64 = item_obj
            .get("index")
            .and_then(safe_nonneg_int)
            .ok_or_else(corrupt_recall_link)?;
        let index = usize::try_from(index_u64).map_err(|_| corrupt_recall_link())?;
        let item_call_ref = match item_obj.get("callRef") {
            None => None,
            Some(val) => Some(
                nonempty(Some(val))
                    .ok_or_else(corrupt_recall_link)?
                    .to_owned(),
            ),
        };
        let item_response_ref = match item_obj.get("responseRef") {
            None => None,
            Some(val) => Some(
                nonempty(Some(val))
                    .ok_or_else(corrupt_recall_link)?
                    .to_owned(),
            ),
        };
        candidates.push(RecallCandidateLocator {
            reference,
            message_id,
            role,
            index,
            call_ref: item_call_ref,
            response_ref: item_response_ref,
        });
    }
    Ok(RecallRequestLink {
        call_ref,
        answer_ref,
        query,
        cursor,
        status,
        next,
        cap,
        candidates,
    })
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
        "modelBindingHash": model_binding_hash(sampling.model, sampling.provider, sampling.entry),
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

/// 主输入原记录已有可信 `submitter` 时，才检查本 turn 的已纳入外部输入。
///
/// 恰有一条，且它的 id 与 `requestId` 都是这次主请求的输入时，返回该 id。
/// 没有提交者、排队、其他 turn、内部消息或多条已纳入输入都不返回，调用方不写字段。
pub(crate) fn submitter_input_id(
    records: &BTreeMap<String, Value>,
    turn_id: &str,
    request_id: &str,
) -> Option<String> {
    if turn_id.is_empty() || request_id.is_empty() {
        return None;
    }
    let owner = records.get(&format!("input:{request_id}"))?;
    if submitter_snapshot(owner).is_none() {
        return None;
    }
    let mut found = false;
    for (key, input) in records {
        let Some(id) = key.strip_prefix("input:") else {
            continue;
        };
        if input["turnId"].as_str() != Some(turn_id)
            || !matches!(input["status"].as_str(), Some("accepted" | "included"))
        {
            continue;
        }
        if id != request_id || input["requestId"].as_str() != Some(request_id) {
            return None;
        }
        if found {
            return None;
        }
        found = true;
    }
    found.then(|| request_id.to_owned())
}

/// 从输入记录复制独立的 `{namespace,id}`。缺字段或空字符串都不是可信提交者。
pub(crate) fn submitter_snapshot(input: &Value) -> Option<Value> {
    let submitter = input.get("submitter")?;
    let namespace = nonempty(submitter.get("namespace"))?;
    let id = nonempty(submitter.get("id"))?;
    Some(json!({"namespace": namespace, "id": id}))
}

/// 协议与自定义 Protocol 看到的请求。无内部归属/召回/摘要版本/延迟目录/技能披露私有字段时原样借用。
pub(crate) fn provider_request(request: &Value) -> Cow<'_, Value> {
    if request.get("submitterInputId").is_none()
        && request.get("submitter").is_none()
        && request.get("recallSynthesis").is_none()
        && request.get("recallFor").is_none()
        && request.get("summaryMaterialVersion").is_none()
        && request.get("discoverableTools").is_none()
        && request.get("admittedTools").is_none()
        && request.get("skillDisclosure").is_none()
        && request.get("catalogSkills").is_none()
    {
        return Cow::Borrowed(request);
    }
    let mut copy = request.clone();
    if let Some(object) = copy.as_object_mut() {
        object.remove("submitterInputId");
        object.remove("submitter");
        object.remove("recallSynthesis");
        object.remove("recallFor");
        object.remove("summaryMaterialVersion");
        object.remove("discoverableTools");
        object.remove("admittedTools");
        object.remove("skillDisclosure");
        object.remove("catalogSkills");
    }
    Cow::Owned(copy)
}

fn nonempty(value: Option<&Value>) -> Option<&str> {
    value
        .and_then(Value::as_str)
        .filter(|text| !text.is_empty())
}

/// 写入已经按实际发送投影算好的输入估值。
///
/// 只改 `contextBudget.estimatedInputTokens`。`modelBindingHash`、窗口、输出预留和
/// headroom 保持原值；没有预算快照的旧请求不补字段。估值本身由调用方用与发送
/// 相同的投影算出，这里不读技能快照，也不把绑定哈希交给协议。
pub(crate) fn save_estimated_input(request: &mut Value, tokens: u64) {
    if request.get("contextBudget").is_some() {
        request["contextBudget"]["estimatedInputTokens"] = json!(tokens);
    }
}

/// A replacement is a new frozen payload under the original model binding.
/// Pure marker revisions do not call this; legacy requests stay without a basis.
///
/// 这里只重算请求上已经写好的消息和工具。技能正文不在冻结消息里，调用方要计入
/// 快照正文时先投影，再 [`save_estimated_input`]。
pub(crate) fn reestimate_budget(request: &mut Value) {
    if request.get("contextBudget").is_some() {
        save_estimated_input(request, estimate_input_tokens(request) as u64);
    }
}

#[cfg(test)]
mod tests {
    use super::{
        Attribution, Purpose, Sampling, build_request, model_binding_hash, provider_request,
        reestimate_budget, save_estimated_input, submitter_input_id, submitter_snapshot,
    };
    use crate::llm::chat_completions::estimate_input_tokens;
    use serde_json::{Value, json};
    use std::collections::BTreeMap;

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
                let binding_hash = model_binding_hash("prov/text", &provider, &entry);
                assert_eq!(request["modelBindingHash"], binding_hash);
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
                assert_eq!(request["modelBindingHash"], binding_hash);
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

    fn records(inputs: Vec<Value>) -> BTreeMap<String, Value> {
        inputs
            .into_iter()
            .map(|input| {
                (
                    format!("input:{}", input["requestId"].as_str().unwrap()),
                    input,
                )
            })
            .collect()
    }

    fn owner(submitter: Option<Value>) -> Value {
        let mut input = json!({"requestId":"r1","status":"accepted","turnId":"t1","content":"a"});
        if let Some(submitter) = submitter {
            input["submitter"] = submitter;
        }
        input
    }

    #[test]
    fn one_included_external_input_keeps_only_its_id() {
        let id = submitter_input_id(
            &records(vec![
                owner(Some(json!({"namespace":"mail","id":"a","extra":"drop"}))),
                json!({"requestId":"queued","status":"queued","content":"b","submitter":{"namespace":"mail","id":"b"}}),
                json!({"requestId":"old","status":"accepted","turnId":"t0"}),
            ]),
            "t1",
            "r1",
        )
        .unwrap();
        assert_eq!(id, "r1");
        let snapshot = submitter_snapshot(&owner(Some(json!({
            "namespace":"mail","id":"a","token":"secret"
        }))))
        .unwrap();
        assert_eq!(snapshot, json!({"namespace":"mail","id":"a"}));
        assert!(
            submitter_input_id(
                &records(vec![
                    owner(Some(json!({"namespace":"mail","id":"a"}))),
                    json!({"requestId":"note","status":"accepted","turnId":"t1"}),
                ]),
                "t1",
                "r1",
            )
            .is_none(),
            "同 turn 第二条已纳入输入没有提交者"
        );
    }

    #[test]
    fn missing_or_shared_turns_omit_the_input_id() {
        let trusted = json!({"namespace":"mail","id":"a"});
        assert!(submitter_input_id(&records(vec![owner(None)]), "t1", "r1").is_none());
        assert!(
            submitter_input_id(
                &records(vec![owner(Some(json!({"namespace":"","id":"a"})))]),
                "t1",
                "r1",
            )
            .is_none()
        );
        assert!(
            submitter_input_id(
                &records(vec![
                    owner(Some(trusted.clone())),
                    json!({"requestId":"r2","status":"accepted","turnId":"t1","delivery":"claimed","submitter":{"namespace":"mail","id":"b"}}),
                ]),
                "t1",
                "r1",
            )
            .is_none(),
            "claim 纳入第二条后没有提交者"
        );
        let mut other = owner(Some(trusted));
        other["requestId"] = json!("r2");
        assert!(submitter_input_id(&records(vec![other]), "t1", "r1").is_none());
        assert!(submitter_snapshot(&json!({"submitter":{"namespace":"mail"}})).is_none());
    }

    #[test]
    fn provider_request_drops_only_the_internal_binding() {
        let plain = json!({"model":"m","messages":[]});
        assert!(matches!(
            provider_request(&plain),
            std::borrow::Cow::Borrowed(_)
        ));
        let request = json!({
            "model":"m",
            "messages":[{"role":"user","content":"a"}],
            "submitterInputId":"r1",
            "submitter":{"namespace":"mail","id":"a"},
            "summaryMaterialVersion": 1,
            "recallSynthesis": true,
            "recallFor": {"callRef":"c1","answerRef":"a1","query":"q","status":"matches","next":null,"cap":4096,"candidates":[{"ref":"r1","messageId":"message:main:1","role":"tool","index":1}]},
            "discoverableTools": ["orders_lookup"],
            "admittedTools": [{"name": "orders_lookup", "fingerprint": "a".repeat(64)}],
        });
        let outbound = provider_request(&request);
        assert!(outbound.get("submitterInputId").is_none());
        assert!(outbound.get("submitter").is_none());
        assert!(outbound.get("summaryMaterialVersion").is_none());
        assert!(outbound.get("recallSynthesis").is_none());
        assert!(outbound.get("recallFor").is_none());
        assert!(outbound.get("discoverableTools").is_none());
        assert!(outbound.get("admittedTools").is_none());
        assert_eq!(outbound["messages"], request["messages"]);
        assert_eq!(request["submitterInputId"], "r1");
        assert_eq!(request["summaryMaterialVersion"], 1);
        assert_eq!(request["recallSynthesis"], true);
        assert_eq!(request["discoverableTools"], json!(["orders_lookup"]));
        assert_eq!(
            request["admittedTools"],
            json!([{"name": "orders_lookup", "fingerprint": "a".repeat(64)}])
        );
    }

    #[test]
    fn parse_recall_link_validates_strict_shape_and_candidate_uniqueness() {
        let valid = json!({
            "callRef": "c1",
            "answerRef": "a1",
            "query": "耗时",
            "status": "matches",
            "next": null,
            "cap": 4096,
            "candidates": [
                {"ref": "r1", "messageId": "message:main:2", "role": "tool", "index": 2, "callRef": "orig-1"},
                {"ref": "r2", "messageId": "message:main:3", "role": "assistant", "index": 3, "responseRef": "resp-1"}
            ]
        });
        let link = super::parse_recall_link(&valid).unwrap();
        assert_eq!(link.call_ref, "c1");
        assert_eq!(link.candidates.len(), 2);
        assert_eq!(link.to_value(), valid);

        let partial = json!({
            "callRef": "c1",
            "answerRef": "a1",
            "query": "耗时",
            "cursor": "cur-0",
            "status": "partial",
            "next": {"query": "耗时", "cursor": "cur-1"},
            "cap": 2048,
            "candidates": [
                {"ref": "r1", "messageId": "message:main:2", "role": "tool", "index": 2}
            ]
        });
        assert_eq!(
            super::parse_recall_link(&partial).unwrap().to_value(),
            partial
        );

        for bad in [
            json!(null),
            json!({"callRef":"c1","answerRef":"a1","query":"q","status":"matches","next":null,"cap":4096,"candidates":[],"extra":1}),
            json!({"callRef":"c1","answerRef":"a1","query":"q","status":"matches","next":{"query":"q","cursor":"c"},"cap":4096,"candidates":[{"ref":"r1","messageId":"m","role":"tool","index":1}]}),
            json!({"callRef":"c1","answerRef":"a1","query":"q","status":"partial","next":null,"cap":4096,"candidates":[{"ref":"r1","messageId":"m","role":"tool","index":1}]}),
            json!({"callRef":"c1","answerRef":"a1","query":"q","status":"matches","next":null,"cap":0,"candidates":[{"ref":"r1","messageId":"m","role":"tool","index":1}]}),
            json!({"callRef":"c1","answerRef":"a1","query":"q","status":"matches","next":null,"cap":4096,"candidates":[{"ref":"r1","messageId":"m","role":"tool","index":1},{"ref":"r1","messageId":"m2","role":"tool","index":2}]}),
            json!({"callRef":"c1","answerRef":"a1","query":"q","status":"matches","next":null,"cap":4096,"candidates":[{"ref":"r1","messageId":"m","role":"user","index":1}]}),
        ] {
            assert_eq!(
                super::parse_recall_link(&bad).unwrap_err().code,
                "corrupt-session",
                "{bad}"
            );
        }
    }

    #[test]
    fn save_estimated_input_changes_only_the_estimate() {
        let (_, mut request) = build_request(
            Sampling {
                model: "prov/text",
                max_output_tokens: Some(32),
                entry: &json!({"id":"text","contextTokens":4096,"maxOutputTokens":256}),
                provider: &json!({"id":"prov"}),
            },
            &[json!({"role":"user","content":"a"})],
            &[],
            attribution(),
        );
        let hash = request["modelBindingHash"].clone();
        let basis = request["contextBudget"].clone();
        save_estimated_input(&mut request, 99);
        assert_eq!(request["modelBindingHash"], hash);
        assert_eq!(request["contextBudget"]["estimatedInputTokens"], 99);
        for key in ["contextTokens", "reservedOutputTokens", "headroomTokens"] {
            assert_eq!(request["contextBudget"][key], basis[key]);
        }
        let mut legacy = json!({"modelBindingHash": "h"});
        save_estimated_input(&mut legacy, 1);
        assert_eq!(legacy, json!({"modelBindingHash": "h"}));
    }
}
