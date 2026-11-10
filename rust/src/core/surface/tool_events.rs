//! Lazy tool metadata events from one notice's fixed physical facts.
//!
//! Session owns capture, current authorization, notifications and lifecycle.
//! This cursor only interprets original identities and saved scalar fields: it
//! reads no artifact, parses no arguments and never copies or serializes a tool
//! body. One event is interpreted when it is actually delivered, so the watch
//! owner releases a whole notification after its last delivery — including an
//! empty initial set — without looking ahead at another event's fields.
//!
//! Status shares [`super::facts`]' pairing/active rules; conversation identity,
//! loop-round scoping and turn ownership share [`super::activity`]'s projection,
//! so the watch cannot reinterpret a second copy of the facts.

use std::collections::{BTreeMap, BTreeSet};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use super::activity::visible_bindings;
use super::fact_scope::{corrupt, text};
use super::facts::{FactsRuntime, call_status};
use crate::errors::Result;
use crate::util::epoch_ms;

type Records = BTreeMap<String, Value>;

/// One notice's prepared tool selection and its fixed physical facts.
///
/// The owned records clone is the contract's single current-delivery material
/// cache: it lives only while this group is being delivered, never in the
/// queue's pending notices, and no event is built before it is reached.
pub(crate) struct ToolEventCursor {
    records: Records,
    runtime: FactsRuntime,
    commit_seq: u64,
    session_id: String,
    selected: Vec<Selected>,
    position: usize,
}

struct Selected {
    reference: String,
    turn: String,
    conversation: String,
}

impl ToolEventCursor {
    /// Select one notice's tool items; identity damage fails before delivery.
    ///
    /// `call_refs` selects the notification's changed ids in their own order:
    /// unknown refs are ignored, each existing ref is delivered once, and no
    /// deletion event is synthesized. `None` walks the original first-insertion
    /// call order. `conversation_id` narrows the same visible conversations the
    /// activity projection shows (loop rounds included).
    pub(crate) fn prepare(
        records: &Records,
        order: &[String],
        commit_seq: u64,
        active_tool_calls: &BTreeSet<String>,
        conversation_id: Option<&str>,
        call_refs: Option<Vec<String>>,
    ) -> Result<Self> {
        let (session_id, bindings, visible) = visible_bindings(records, order)?;
        // Every committed call must agree with its frozen turn/input owner, so
        // laziness cannot hide damaged identities behind undelivered items.
        let mut calls: BTreeMap<&str, (&str, &str)> = BTreeMap::new();
        for key in order.iter().filter(|key| key.starts_with("call:")) {
            let call = records.get(key).ok_or_else(corrupt)?;
            let reference = text(call, "callRef")?;
            if key != &format!("call:{reference}") {
                return Err(corrupt());
            }
            let turn = text(call, "turnId")?;
            let binding = bindings.get(turn).ok_or_else(corrupt)?;
            if text(call, "requestId")? != binding.submission {
                return Err(corrupt());
            }
            calls.insert(reference, (turn, &binding.conversation));
        }
        let mut selected = Vec::new();
        match call_refs {
            None => {
                // Original first-insertion call order, never the ref-sorted map.
                for key in order.iter().filter(|key| key.starts_with("call:")) {
                    let reference = &key["call:".len()..];
                    let Some((turn, conversation)) = calls.get(reference) else {
                        continue;
                    };
                    if !visible.contains(*conversation)
                        || conversation_id.is_some_and(|id| id != *conversation)
                    {
                        continue;
                    }
                    selected.push(Selected {
                        reference: reference.to_owned(),
                        turn: (*turn).to_owned(),
                        conversation: (*conversation).to_owned(),
                    });
                }
            }
            Some(refs) => {
                let mut seen = BTreeSet::new();
                for reference in refs {
                    let Some((turn, conversation)) = calls.get(reference.as_str()) else {
                        continue;
                    };
                    if !seen.insert(reference.clone())
                        || !visible.contains(*conversation)
                        || conversation_id.is_some_and(|id| id != *conversation)
                    {
                        continue;
                    }
                    selected.push(Selected {
                        reference,
                        turn: (*turn).to_owned(),
                        conversation: (*conversation).to_owned(),
                    });
                }
            }
        }
        Ok(Self {
            records: records.clone(),
            runtime: FactsRuntime {
                active_tool_calls: active_tool_calls.clone(),
            },
            commit_seq,
            session_id,
            selected,
            position: 0,
        })
    }

    /// Exact remaining count, valid before and after each delivery.
    pub(crate) fn remaining(&self) -> usize {
        self.selected.len() - self.position
    }

    /// Interpret the next selected call: saved scalar fields only.
    pub(crate) fn next_event(&mut self) -> Result<Value> {
        let Some(item) = self.selected.get(self.position) else {
            return Err(corrupt());
        };
        let call = self
            .records
            .get(&format!("call:{}", item.reference))
            .ok_or_else(corrupt)?;
        let event = json!({
            "type": "tool",
            "sessionId": self.session_id,
            "commitSeq": self.commit_seq,
            "conversationId": item.conversation,
            "turnId": item.turn,
            "callRef": item.reference,
            "name": text(call, "name")?,
            "status": call_status(
                &self.records, &item.reference, call, &item.turn, &item.conversation, &self.runtime,
            )?,
            "startedAt": saved_time(call, "startedAt")?,
            "finishedAt": saved_time(call, "finishedAt")?,
            "argsDigest": args_digest(call)?,
        });
        self.position += 1;
        Ok(event)
    }
}

/// The saved instant as written, or null: never the clock, never inferred.
fn saved_time<'a>(call: &'a Value, field: &str) -> Result<Option<&'a str>> {
    let Some(value) = call.get(field).filter(|value| !value.is_null()) else {
        return Ok(None);
    };
    value
        .as_str()
        .filter(|at| !at.is_empty() && epoch_ms(at).is_some())
        .ok_or_else(corrupt)
        .map(Some)
}

fn is_sha256_hex(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

/// The writer's persisted form of oversized raw arguments: an address, not text.
fn arguments_marker(raw: &str) -> bool {
    let Some(rest) = raw.strip_prefix("{\"argumentsRef\":\"") else {
        return false;
    };
    let Some(hex) = rest.get(..64).filter(|hex| is_sha256_hex(hex)) else {
        return false;
    };
    let Some(rest) = rest[hex.len()..].strip_prefix("\",\"bytes\":") else {
        return false;
    };
    let Some(digits) = rest.strip_suffix('}') else {
        return false;
    };
    !digits.is_empty()
        && (digits == "0"
            || (digits.as_bytes()[0].is_ascii_digit()
                && digits.as_bytes()[0] != b'0'
                && digits.bytes().all(|byte| byte.is_ascii_digit())))
}

/// The original arguments digest, or null when the original text was not saved.
///
/// A saved digest is reused only in its strict stored form. Otherwise the saved
/// raw text is hashed as UTF-8 without parsing it. The writer's `argumentsRef`
/// marker names an artifact only — never the original text — so it yields null
/// instead of a digest of the marker or of serialized business arguments.
fn args_digest(call: &Value) -> Result<Option<String>> {
    if let Some(saved) = call.get("argsDigest") {
        let digest = saved
            .as_str()
            .filter(|digest| is_sha256_hex(digest))
            .ok_or_else(corrupt)?;
        return Ok(Some(digest.to_owned()));
    }
    let Some(raw) = call.get("rawArguments").and_then(Value::as_str) else {
        return Ok(None);
    };
    if arguments_marker(raw) {
        return Ok(None);
    }
    Ok(Some(format!("{:x}", Sha256::digest(raw.as_bytes()))))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    const MAIN: &str = "conversation:main";
    const ROOT: &str = "conversation:investigation:scan";
    const AT: &str = "2026-01-01T10:00:00Z";

    struct Snapshot {
        records: Records,
        order: Vec<String>,
    }

    impl Snapshot {
        fn new(kind: &str) -> Self {
            let mut result = Self {
                records: Records::new(),
                order: Vec::new(),
            };
            result.put(
                "session",
                json!({"sessionId":"s1", "kind":kind, "channel":"test", "createdAt":AT}),
            );
            result.put(MAIN, json!({"conversationId":"main-id","messageCount":0}));
            result
        }
        fn put(&mut self, key: &str, value: Value) {
            if !self.records.contains_key(key) {
                self.order.push(key.into());
            }
            self.records.insert(key.into(), value);
        }
        fn input(&mut self, id: &str, status: &str, turn: Option<&str>) {
            self.put(
                &format!("input:{id}"),
                json!({"requestId":id, "status":status, "turnId":turn, "acceptedAt":AT}),
            );
        }
        fn turn(&mut self, turn: &str, input: &str, status: &str) {
            self.put(
                &format!("turn:{turn}"),
                json!({"turnId":turn, "requestId":input, "status":status, "startedAt":AT}),
            );
        }
        fn conversation(&mut self, key: &str, id: &str, turn: &str) {
            self.put(
                key,
                json!({"key":key, "conversationId":id, "turnId":turn, "messageCount":0}),
            );
        }
        /// 工具归属的冻结 request owner：binding 的唯一来源。
        fn request(&mut self, turn: &str, key: &str) {
            self.put(
                &format!("request:ans-{turn}"),
                json!({"owner":{"submissionId":"r1","turnId":turn,"conversationKey":key},
                    "origin":"test","purpose":"answer","frozenAt":AT}),
            );
        }
        fn call(&mut self, reference: &str, turn: &str) {
            self.put(
                &format!("call:{reference}"),
                json!({
                    "callRef":reference, "name":"fetch", "requestId":"r1",
                    "turnId":turn, "status":"succeeded", "evidence":{"value":true},
                }),
            );
        }
        /// A paired declaration then receipt makes the call observably completed.
        fn pair(&mut self, reference: &str, conversation: &str, turn: &str, base: u64) {
            self.put(
                &format!("message:{conversation}:{base}"),
                json!({"index":base, "role":"assistant", "turnId":turn,
                    "toolCalls":[{"callRef":reference, "id":"p0", "name":"fetch"}]}),
            );
            self.put(
                &format!("message:{conversation}:{}", base + 1),
                json!({"index":base + 1, "role":"tool", "turnId":turn,
                    "callRef":reference, "callId":"p0", "name":"fetch", "isError":false}),
            );
        }
        fn cursor(&self, refs: Option<Vec<&str>>) -> ToolEventCursor {
            ToolEventCursor::prepare(
                &self.records,
                &self.order,
                19,
                &BTreeSet::new(),
                None,
                refs.map(|refs| refs.into_iter().map(str::to_owned).collect()),
            )
            .unwrap()
        }
        fn refs_of(&self, refs: Option<Vec<&str>>) -> Vec<String> {
            let mut cursor = self.cursor(refs);
            let mut refs = Vec::new();
            while cursor.remaining() > 0 {
                refs.push(
                    cursor.next_event().unwrap()["callRef"]
                        .as_str()
                        .unwrap()
                        .to_owned(),
                );
            }
            refs
        }
        fn error(&self, refs: Option<Vec<&str>>) -> (String, u16) {
            let mut cursor = self.cursor(refs);
            let error = cursor.next_event().unwrap_err();
            (error.code, error.status)
        }
        /// Construction-time damage: `prepare` itself must fail before delivery.
        fn prepare_error(&self, refs: Option<Vec<&str>>) -> (String, u16) {
            let error = match ToolEventCursor::prepare(
                &self.records,
                &self.order,
                19,
                &BTreeSet::new(),
                None,
                refs.map(|refs| refs.into_iter().map(str::to_owned).collect()),
            ) {
                Err(error) => error,
                Ok(_) => panic!("prepare must reject damaged identities"),
            };
            (error.code, error.status)
        }
    }

    #[test]
    fn initial_order_and_supplied_refs_keep_physical_and_notice_order() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.input("r1", "accepted", Some("t1"));
        snapshot.turn("t1", "r1", "completed");
        snapshot.request("t1", "conversation:main");
        snapshot.pair("c2", "main-id", "t1", 0);
        snapshot.pair("c1", "main-id", "t1", 10);
        // Insertion order c2, c1; the initial walk must not become ref order.
        snapshot.call("c2", "t1");
        snapshot.call("c1", "t1");
        let mut cursor = snapshot.cursor(None);
        assert_eq!(cursor.remaining(), 2);
        let first = cursor.next_event().unwrap();
        assert_eq!(first["callRef"], "c2");
        assert_eq!(first["sessionId"], "s1");
        assert_eq!(first["commitSeq"], 19);
        assert_eq!(first["conversationId"], "main-id");
        assert_eq!(first["turnId"], "t1");
        assert_eq!(
            first["status"], "completed",
            "pairing makes success observable"
        );
        assert_eq!(first["startedAt"], Value::Null);
        assert_eq!(first["finishedAt"], Value::Null);
        assert!(!first.to_string().contains("SECRET"));
        let second = cursor.next_event().unwrap();
        assert_eq!(second["callRef"], "c1");
        assert_eq!(cursor.remaining(), 0);
        let mut keys = first
            .as_object()
            .unwrap()
            .keys()
            .cloned()
            .collect::<Vec<_>>();
        keys.sort();
        assert_eq!(
            keys,
            [
                "argsDigest",
                "callRef",
                "commitSeq",
                "conversationId",
                "finishedAt",
                "name",
                "sessionId",
                "startedAt",
                "status",
                "turnId",
                "type"
            ]
        );
        // Supplied refs keep notice order, dedup, and ignore unknown ones.
        assert_eq!(
            snapshot.refs_of(Some(vec!["c1", "gone", "c1", "c2"])),
            ["c1", "c2"]
        );
        assert!(snapshot.refs_of(Some(vec![])).is_empty());
    }

    #[test]
    fn digest_states_and_conversation_scope_follow_the_original_facts() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.input("r1", "accepted", Some("t1"));
        snapshot.turn("t1", "r1", "completed");
        snapshot.turn("t2", "r1", "completed");
        snapshot.conversation(ROOT, "root-id", "t2");
        snapshot.request("t1", "conversation:main");
        snapshot.request("t2", ROOT);
        // Inline raw text hashes the saved UTF-8; a saved digest is reused.
        snapshot.call("inline", "t1");
        snapshot.records.get_mut("call:inline").unwrap()["rawArguments"] =
            json!("{\"word\":\"hi\"}");
        snapshot.records.get_mut("call:inline").unwrap()["argsDigest"] = json!("aa".repeat(32));
        // The reference marker is an address, never a digest of the marker text.
        snapshot.call("referenced", "t1");
        snapshot.records.get_mut("call:referenced").unwrap()["rawArguments"] = json!(format!(
            "{{\"argumentsRef\":\"{}\",\"bytes\":9}}",
            "ab".repeat(32)
        ));
        // Missing rawArguments stays null too.
        snapshot.call("bare", "t2");
        snapshot
            .records
            .get_mut("call:bare")
            .unwrap()
            .as_object_mut()
            .unwrap()
            .remove("rawArguments");
        let mut cursor = snapshot.cursor(None);
        let digest = |event: &Value| event["argsDigest"].clone();
        let inline = cursor.next_event().unwrap();
        assert_eq!(digest(&inline), json!("aa".repeat(32)));
        let referenced = cursor.next_event().unwrap();
        assert_eq!(digest(&referenced), Value::Null);
        let bare = cursor.next_event().unwrap();
        assert_eq!(digest(&bare), Value::Null);
        assert_eq!(bare["conversationId"], "root-id");
        // conversation scope keeps the main calls and drops the investigation's.
        let mut scoped = ToolEventCursor::prepare(
            &snapshot.records,
            &snapshot.order,
            19,
            &BTreeSet::new(),
            Some("main-id"),
            None,
        )
        .unwrap();
        let mut refs = Vec::new();
        while scoped.remaining() > 0 {
            refs.push(
                scoped.next_event().unwrap()["callRef"]
                    .as_str()
                    .unwrap()
                    .to_owned(),
            );
        }
        assert_eq!(refs, ["inline", "referenced"]);
        // A saved digest that is not strict stored form is damage, not data.
        snapshot.records.get_mut("call:referenced").unwrap()["argsDigest"] = json!("ZZ");
        snapshot.records.get_mut("call:referenced").unwrap()["rawArguments"] = json!("{}");
        assert_eq!(
            snapshot.error(Some(vec!["referenced"])).0,
            "corrupt-session"
        );
    }

    #[test]
    fn identity_damage_fails_before_any_delivery() {
        let mut snapshot = Snapshot::new("interactive");
        snapshot.input("r1", "accepted", Some("t1"));
        snapshot.turn("t1", "r1", "completed");
        snapshot.request("t1", "conversation:main");
        snapshot.call("c1", "t1");
        // A call whose requestId is not its turn's opening input is damage.
        snapshot.records.get_mut("call:c1").unwrap()["requestId"] = json!("r9");
        assert_eq!(snapshot.prepare_error(None).0, "corrupt-session");
        assert_eq!(
            snapshot.prepare_error(Some(vec!["c1"])).0,
            "corrupt-session"
        );
        // A call in a turn without a conversation binding is unreachable damage.
        snapshot.turn("lonely", "r1", "running");
        snapshot.call("c2", "lonely");
        assert_eq!(snapshot.prepare_error(None).0, "corrupt-session");
    }
}
