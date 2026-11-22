//! 恢复重放的判定读取：一个输入自己最后一轮 answer 已经作出的失败。
//!
//! 一次发送在派发**之前**登记 attempt，又在同一个日志 id 下用终态记录补全它；
//! 进程死在这两次写之间时，失败已经落成 `failed` + `code`（以及记录允许保留的
//! 那一份诊断），输入的终态却没有提交。恢复因此可以重放这个判定，而不是把输入
//! 改写成「没人判过」的 `result-unknown`：`code` 与诊断都读自记录，既不重新派发
//! 也不重新推导原因。
//!
//! 只读、无 I/O、无授权，与其它 surface 投影一样是提交记录的纯函数。

use std::collections::BTreeMap;

use serde_json::Value;

use super::request;
use crate::records::attempt::select_attempts;

type Records = BTreeMap<String, Value>;

/// 不是判定的失败码：`stop-unknown` 是停止决定对一次未确认发送的收尾，
/// 那次发送的结局是丢了而不是判过，因此仍可重发。
const UNJUDGED: [&str; 1] = ["stop-unknown"];

/// 一个输入自己那条 answer 采样上已结束的失败判定。
pub(crate) struct Verdict {
    pub(crate) code: String,
    pub(crate) details: Option<Value>,
}

/// 这个输入最后一轮 answer 已经判定的失败，或 `None`。
///
/// `turn` 与 `conversation` 收窄归属：interactive 的主对话与它的主 turn，
/// 委派 child 自己的 conversation 与 turn；generation 与流程直接请求没有这两项。
/// 只有**最新**那条匹配请求的**最后一个** attempt 说话——这一轮早已越过的更早
/// 失败（例如被压缩盖过的端点溢出）是历史，不是这条输入的终态；`pending` 的最后
/// 一个 attempt 是一次被打断的发送，也不是判定。
///
/// 判决只认输入自己的 answer 采样：`purpose` 为 `answer`（老记录没有该字段），
/// 且冻结 `owner` 的 submissionId/turnId/conversationKey 与本次一致。别的采样
/// 角色（一次问答的 `ask`、阻塞压缩的 `summary`）与别的输入都不回答这里的问题。
pub(crate) fn judged(
    records: &Records,
    order: &[String],
    request_id: &str,
    turn: Option<&str>,
    conversation: Option<&str>,
) -> crate::errors::Result<Option<Verdict>> {
    let attempts = select_attempts(records, order)?;
    let mut latest = None;
    for attempt in &attempts {
        let Some(frozen) = records
            .get(&format!("request:{}", attempt.request_reference))
            .filter(|value| value.is_object())
        else {
            continue;
        };
        if own_answer(records, frozen, request_id, turn, conversation)? {
            latest = Some(attempt.request_reference);
        }
    }
    let Some(reference) = latest else {
        return Ok(None);
    };
    let Some(attempt) = attempts
        .iter()
        .filter(|attempt| attempt.request_reference == reference)
        .max_by_key(|attempt| attempt.number)
    else {
        return Ok(None);
    };
    Ok(verdict_of(attempt.value))
}

/// 一条已提交 attempt 记录已经作出的失败判定;不是判定时 `None`。
///
/// 判据只有记录自身：`failed` 且带非空 `code`，`stop-unknown` 除外。诊断经写入
/// 前那道门再取一次——持久过的值原样通过，所以这里读到的就是记录上那一份。
pub(crate) fn verdict_of(attempt: &Value) -> Option<Verdict> {
    if attempt["status"] != "failed" {
        return None;
    }
    let error = &attempt["error"];
    let code = error["code"]
        .as_str()
        .filter(|code| !code.is_empty() && !UNJUDGED.contains(code))?;
    Some(Verdict {
        code: code.to_owned(),
        details: crate::core::model::public_diagnostics(error.get("details")),
    })
}

/// 一条冻结请求是不是这个输入自己的 answer 采样。
fn own_answer(
    records: &Records,
    frozen: &Value,
    request_id: &str,
    turn: Option<&str>,
    conversation: Option<&str>,
) -> crate::errors::Result<bool> {
    if frozen["purpose"]
        .as_str()
        .is_some_and(|purpose| purpose != "answer")
        || frozen["origin"] == "manual-compaction"
    {
        return Ok(false);
    }
    let owner = request::resolved(records, frozen)?;
    Ok(owner.submission == Some(request_id)
        && owner.turn == turn
        && owner.conversation == conversation)
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use serde_json::{Value, json};

    use super::judged;

    /// 一份最小记录集:一个输入、它的主 turn、主对话与若干请求/attempt。
    struct Seeded {
        records: BTreeMap<String, Value>,
        order: Vec<String>,
    }

    impl Seeded {
        fn new(frozen: &[(&str, Value)], attempts: &[(&str, Value)]) -> Self {
            let mut seeded = Self {
                records: BTreeMap::new(),
                order: Vec::new(),
            };
            seeded.push(
                "input:r1",
                json!({"requestId": "r1", "content": "hi", "status": "accepted", "turnId": "t1"}),
            );
            seeded.push(
                "turn:t1",
                json!({"turnId": "t1", "requestId": "r1", "status": "running"}),
            );
            seeded.push(
                "conversation:main",
                json!({"key": "conversation:main", "conversationId": "c1", "turnId": "t1",
                       "requestId": "r1", "status": "working"}),
            );
            for (key, value) in frozen.iter().chain(attempts) {
                seeded.push(key, value.clone());
            }
            seeded
        }

        fn push(&mut self, key: &str, value: Value) {
            self.records.insert(key.to_owned(), value);
            self.order.push(key.to_owned());
        }

        /// 主对话里这条输入自己的那一轮。
        fn judged(&self) -> Option<(String, Value)> {
            judged(
                &self.records,
                &self.order,
                "r1",
                Some("t1"),
                Some("conversation:main"),
            )
            .unwrap()
            .map(|verdict| (verdict.code, verdict.details.unwrap_or(Value::Null)))
        }

        fn code(&self) -> Option<String> {
            self.judged().map(|(code, _)| code)
        }
    }

    fn answer() -> (&'static str, Value) {
        (
            "request:a1",
            json!({"model": "p/m", "origin": "interactive-turn", "purpose": "answer",
                   "owner": {"submissionId": "r1", "turnId": "t1",
                             "conversationKey": "conversation:main"},
                   "messages": [{"role": "user", "content": "hi"}], "frozenAt": "t0"}),
        )
    }

    fn attempt(number: u64, status: &str, code: Option<&str>) -> (&'static str, Value) {
        let mut value = json!({"number": number, "status": status});
        if let Some(code) = code {
            value["error"] = json!({"code": code, "details": {"upstream": {"type": "api_error"}}});
        }
        let key = if number == 1 {
            "attempt:a1:1"
        } else {
            "attempt:a1:2"
        };
        (key, value)
    }

    /// 最后一个 attempt 已判定失败:code 与记录里的诊断一起回报。
    #[test]
    fn the_last_attempt_answers_with_its_recorded_diagnostic() {
        let seeded = Seeded::new(&[answer()], &[attempt(1, "failed", Some("model-error"))]);
        assert_eq!(
            seeded.judged(),
            Some((
                "model-error".into(),
                json!({"upstream": {"type": "api_error"}})
            ))
        );
        // 更早的失败被这一轮越过,最后一个 attempt 是判定者。
        let moved_on = Seeded::new(
            &[answer()],
            &[
                attempt(1, "failed", Some("context-overflow")),
                attempt(2, "failed", Some("transport")),
            ],
        );
        assert_eq!(moved_on.code(), Some("transport".into()));
    }

    /// 最后一个 attempt 没有判定:`pending`、成功与 `stop-unknown` 都不是判定。
    #[test]
    fn only_a_failed_last_attempt_is_a_verdict() {
        for last in [
            attempt(1, "pending", None),
            attempt(1, "succeeded", None),
            attempt(1, "failed", Some("stop-unknown")),
            attempt(1, "failed", Some("")),
            ("attempt:a1:1", json!({"number": 1, "status": "failed"})),
            (
                "attempt:a1:1",
                json!({"number": 1, "status": "failed", "error": {"code": null}}),
            ),
            (
                "attempt:a1:1",
                json!({"number": 1, "status": "failed", "error": "model-error"}),
            ),
        ] {
            let seeded = Seeded::new(&[answer()], &[last]);
            assert_eq!(seeded.judged(), None, "{:?}", seeded.records["request:a1"]);
        }
        // 越过一个已判定的更早失败、停在一个 pending 上:这一次发送没被判过。
        let interrupted = Seeded::new(
            &[answer()],
            &[
                attempt(1, "failed", Some("context-overflow")),
                attempt(2, "pending", None),
            ],
        );
        assert_eq!(interrupted.judged(), None);
    }

    /// 只有输入自己的 answer 采样回答;别的输入、turn、对话与采样角色都不算。
    #[test]
    fn another_owners_round_never_answers_for_this_input() {
        let mut roles = Vec::new();
        for (purpose, expected) in [("summary", None), ("ask", None), ("recall", None)] {
            let mut frozen = answer().1;
            frozen["purpose"] = json!(purpose);
            roles.push((purpose, frozen, expected));
        }
        for (case, edit, expected) in [
            ("child", "conversation:child:g", None),
            ("earlier turn", "t2", None),
            ("other input", "r2", None),
        ] {
            let mut frozen = answer().1;
            let field = if case == "other input" {
                "submissionId"
            } else if case == "earlier turn" {
                "turnId"
            } else {
                "conversationKey"
            };
            frozen["owner"][field] = json!(edit);
            roles.push((case, frozen, expected));
        }
        // 老记录没有 `purpose` 字段,仍按 answer 读。
        let mut legacy = answer().1;
        legacy.as_object_mut().unwrap().remove("purpose");
        roles.push(("legacy", legacy, Some("model-error")));
        for (case, frozen, expected) in roles {
            let seeded = Seeded::new(
                &[("request:a1", frozen)],
                &[attempt(1, "failed", Some("model-error"))],
            );
            assert_eq!(seeded.code(), expected.map(str::to_owned), "{case}");
        }
        // generation 与流程直接请求没有 turn 与对话:两项都为 None 才匹配。
        let direct = Seeded::new(
            &[(
                "request:a1",
                json!({"model": "p/m", "origin": "generation", "purpose": "answer",
                       "owner": {"submissionId": "r1"}, "messages": [], "frozenAt": "t0"}),
            )],
            &[attempt(1, "failed", Some("model-error"))],
        );
        assert_eq!(
            judged(&direct.records, &direct.order, "r1", None, None)
                .unwrap()
                .map(|verdict| verdict.code),
            Some("model-error".into())
        );
        assert!(
            judged(
                &direct.records,
                &direct.order,
                "r1",
                Some("t1"),
                Some("conversation:main")
            )
            .unwrap()
            .is_none(),
            "带 turn 的读取不把直接请求算成自己的"
        );
    }

    /// 最新那条匹配请求说话:它自己的后继还在发送中时不退回上一条的判定。
    #[test]
    fn the_latest_matching_request_is_the_one_that_speaks() {
        let mut seeded = Seeded::new(&[answer()], &[attempt(1, "failed", Some("model-error"))]);
        seeded.push("request:a2", answer().1);
        let pending = ("attempt:a2:1", attempt(1, "pending", None).1);
        seeded.push(pending.0, pending.1);
        assert_eq!(seeded.judged(), None);
    }
}
