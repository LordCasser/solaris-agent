//! 单次模型尝试:一次协议发送,消费到它的 result 事件。

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::definitions::split_model;
use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::util::{now, remaining};

const STOP_VALUES: [&str; 3] = ["stop", "tools", "length"];
/// 单次采样被同轮原位打断取消时的内部传输信号。
pub(crate) const ATTEMPT_INTERRUPTED: &str = "attempt-interrupted";

struct DeadlineGuard(Option<tokio::task::AbortHandle>);

impl Drop for DeadlineGuard {
    fn drop(&mut self) {
        if let Some(handle) = self.0.take() {
            handle.abort();
        }
    }
}

fn arm_deadline(
    deadline: Option<&str>,
    expired_tx: &tokio::sync::watch::Sender<bool>,
) -> Option<tokio::task::AbortHandle> {
    let deadline = deadline?;
    let delay = remaining(deadline);
    if delay.is_zero() {
        let _ = expired_tx.send(true);
        return None;
    }
    let tx = expired_tx.clone();
    Some(
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            let _ = tx.send(true);
        })
        .abort_handle(),
    )
}

/// 用冻结 payload 发送恰好一次并返回 result 事件。
///
/// `protocol` 为 `None` 时走内置 Chat：`request.model` 的完整 key 必须指向
/// 这次传入的 provider，并精确对应一条目录项。注入协议仍接收原来的
/// `{provider, payload, secret}`。usage/result 事件的计量保存到本次观测句柄;
/// 协议失败转成 [`Error`] 交给 Session 在原终态批冻结已观测值。已声明或运行中收紧
/// 的期限约束等待:到期即停止消费(流被丢弃,远端连接随之关闭),并以 `deadline` 结算。
pub(crate) async fn run_attempt(
    protocol: Option<&dyn Protocol>,
    provider: &Value,
    request: &Value,
    secret: &str,
    deadline: Option<&str>,
    observations: super::observation::Observations,
) -> Result<Value> {
    let _dispatch = super::observation::DispatchGuard(observations.clone());
    let (mut interrupted_rx, mut deadline_rx) = {
        let mut observation = super::observation::lock(&observations);
        if !observation.start(deadline) {
            return Err(Error::model("invalid-stream", false));
        }
        (
            observation.subscribe_interrupt(),
            observation.subscribe_deadline(),
        )
    };
    if *interrupted_rx.borrow_and_update() {
        return Err(Error::new(ATTEMPT_INTERRUPTED, 499));
    }
    let initial_deadline = deadline_rx.borrow_and_update().clone();
    if crate::util::expired(initial_deadline.as_deref()) {
        return Err(Error::deadline());
    }
    // 只复制协议字段。submitterInputId 与提交者身份由 outbound 剥离，也不在这里补回。
    let mut payload = json!({
        "model": request["wireModel"],
        "messages": request["messages"],
        "maxOutputTokens": request["maxOutputTokens"],
    });
    if let Some(tools) = request.get("tools") {
        payload["tools"] = tools.clone();
    }
    let outgoing = json!({"provider": provider, "payload": payload, "secret": secret});
    let (expired_tx, mut expired_rx) = tokio::sync::watch::channel(false);
    let mut _timer = DeadlineGuard(arm_deadline(initial_deadline.as_deref(), &expired_tx));
    if *expired_rx.borrow_and_update() {
        return Err(Error::deadline());
    }
    let open_stream = async {
        match protocol {
            Some(protocol) => protocol.stream(outgoing).await,
            None => {
                let entry = selected_entry(provider, request)?;
                crate::llm::chat_completions::stream_selected(outgoing, entry).await
            }
        }
    };
    tokio::pin!(open_stream);
    let mut events = loop {
        tokio::select! {
            biased;
            changed = interrupted_rx.changed() => {
                if changed.is_ok() && *interrupted_rx.borrow_and_update() {
                    return Err(Error::new(ATTEMPT_INTERRUPTED, 499));
                }
            }
            changed = expired_rx.changed() => {
                if changed.is_ok() && *expired_rx.borrow_and_update() {
                    return Err(Error::deadline());
                }
            }
            changed = deadline_rx.changed() => {
                if changed.is_ok() {
                    let next = deadline_rx.borrow_and_update().clone();
                    if crate::util::expired(next.as_deref()) {
                        return Err(Error::deadline());
                    }
                    _timer = DeadlineGuard(arm_deadline(next.as_deref(), &expired_tx));
                    if *expired_rx.borrow_and_update() {
                        return Err(Error::deadline());
                    }
                }
            }
            opened = &mut open_stream => break opened?,
        }
    };
    let mut result = None;
    loop {
        tokio::select! {
            biased;
            changed = interrupted_rx.changed() => {
                if changed.is_ok() && *interrupted_rx.borrow_and_update() {
                    for _ in 0..64 {
                        use futures_util::FutureExt;
                        let Some(Some(Ok(event))) = events.next().now_or_never() else {
                            break;
                        };
                        if event["type"] == "usage" {
                            let _ = super::observation::lock(&observations).observe(&event);
                        }
                    }
                    return Err(Error::new(ATTEMPT_INTERRUPTED, 499));
                }
            }
            changed = expired_rx.changed() => {
                if changed.is_ok() && *expired_rx.borrow_and_update() {
                    return Err(Error::deadline());
                }
            }
            changed = deadline_rx.changed() => {
                if changed.is_ok() {
                    let next = deadline_rx.borrow_and_update().clone();
                    if crate::util::expired(next.as_deref()) {
                        return Err(Error::deadline());
                    }
                    _timer = DeadlineGuard(arm_deadline(next.as_deref(), &expired_tx));
                    if *expired_rx.borrow_and_update() {
                        return Err(Error::deadline());
                    }
                }
            }
            item = events.next() => {
                let Some(event) = item else {
                    return validate(result);
                };
                let event = event?;
                match event["type"].as_str() {
                    Some("usage") => {
                        super::observation::lock(&observations).observe(&event)?;
                    }
                    Some("result") => {
                        let mut obs = super::observation::lock(&observations);
                        if !obs.discarded {
                            obs.observe(&event)?;
                        }
                    }
                    // delta 在实际协议消费点折入观测句柄;非法已知字段沿原
                    // invalid-stream 失败语义结束本次尝试。唤醒回调只在释放
                    // observation 锁之后调用:observation 锁不得反向取得 state 锁,
                    // 折叠完成后的通知是非阻塞的本地事件,失败静默丢弃。
                    Some("delta") => {
                        let notify = super::observation::lock(&observations).observe_delta(&event)?;
                        if let Some(notify) = notify {
                            notify();
                        }
                    }
                    _ => {}
                }
                if event["type"] == "result" {
                    result = Some(event);
                }
            }
        }
    }
}

/// 完整 key 在同一次路由选中的 provider 上只对应一条目录项。
///
/// 不按 wire 名取第一条。缺项、provider 不一致或 id 重复都是 `invalid-model`,
/// 并且发生在发送之前。
fn selected_entry<'a>(provider: &'a Value, request: &Value) -> Result<&'a Value> {
    let invalid = || Error::new("invalid-model", 400);
    let key = request["model"].as_str().unwrap_or("");
    let (provider_id, model_id) = split_model(key).map_err(|_| invalid())?;
    if provider.get("id").and_then(Value::as_str) != Some(provider_id) {
        return Err(invalid());
    }
    let models = provider
        .get("models")
        .and_then(Value::as_array)
        .ok_or_else(invalid)?;
    let mut found = None;
    for entry in models {
        if entry.get("id").and_then(Value::as_str) == Some(model_id) {
            if found.is_some() {
                return Err(invalid());
            }
            found = Some(entry);
        }
    }
    found.ok_or_else(invalid)
}

/// result 事件必须带文本、已知停止原因及与正文一致的有序 blocks。
fn validate(result: Option<Value>) -> Result<Value> {
    let invalid = || Error::model("invalid-stream", false);
    let mut result = result.ok_or_else(invalid)?;
    let text = result["text"].as_str().ok_or_else(invalid)?;
    if !STOP_VALUES.contains(&result["stop"].as_str().unwrap_or_default()) {
        return Err(invalid());
    }
    let blocks = match result.get("blocks") {
        None => text_blocks(text),
        Some(blocks) => {
            let blocks = blocks.as_array().ok_or_else(invalid)?;
            let mut body = String::new();
            for block in blocks {
                let block = block.as_object().ok_or_else(invalid)?;
                if block.len() != 2 {
                    return Err(invalid());
                }
                let kind = block
                    .get("type")
                    .and_then(Value::as_str)
                    .ok_or_else(invalid)?;
                let part = block
                    .get("text")
                    .and_then(Value::as_str)
                    .ok_or_else(invalid)?;
                match kind {
                    "text" => body.push_str(part),
                    "reasoning" => {}
                    _ => return Err(invalid()),
                }
            }
            if body != text {
                return Err(invalid());
            }
            Value::Array(blocks.clone())
        }
    };
    result["blocks"] = blocks;
    Ok(result)
}

fn text_blocks(text: &str) -> Value {
    if text.is_empty() {
        json!([])
    } else {
        json!([{"type": "text", "text": text}])
    }
}

/// 派发前登记的 attempt 持久记录。
///
/// 派发与结果之间崩溃时,日志里留下一个真实的 `pending` 事实而不是一次
/// 不可见的模型调用;终态记录在同一个日志 id 下替换它。
pub(crate) fn pending_attempt() -> Value {
    json!({"number": 1, "status": "pending", "startedAt": now()})
}

/// 一次已登记 attempt 的开始时间戳;没有登记时为空。
pub(crate) fn started_at(attempt: &Value) -> Option<String> {
    attempt["startedAt"].as_str().map(str::to_owned)
}

/// 已成功 attempt 的持久记录;开始时间沿用其 pending 登记。
pub(crate) fn succeeded_attempt(result: &Value, started_at: Option<&str>) -> Value {
    let mut record = json!({
        "number": 1,
        "status": "succeeded",
        "text": result["text"],
        // Production results have already passed validate; helper-only text results
        // retain the same missing-blocks default without changing the return type.
        "blocks": result.get("blocks").cloned().unwrap_or_else(|| {
            text_blocks(result["text"].as_str().unwrap_or_default())
        }),
        "stop": result["stop"],
        "finishedAt": now(),
    });
    if let Some(started_at) = started_at {
        record["startedAt"] = json!(started_at);
    }
    record
}

/// 重发同一冻结请求时把递增序号写进记录;首次发送保持 number 1。
pub(crate) fn with_number(mut record: Value, number: u64) -> Value {
    if number != 1 {
        record["number"] = json!(number);
    }
    record
}

/// 失败 attempt 的持久记录;开始时间沿用其 pending 登记。
///
/// `details` 是终止本次发送的失败自带的诊断,只经 [`public_diagnostics`] 写入:
/// 没有可公开诊断时记录保持原来的 `{code}` 形状,也不写空对象。
pub(crate) fn failed_attempt(
    code: &str,
    started_at: Option<&str>,
    details: Option<&Value>,
) -> Value {
    let mut record =
        json!({"number": 1, "status": "failed", "error": {"code": code}, "finishedAt": now()});
    if let Some(started_at) = started_at {
        record["startedAt"] = json!(started_at);
    }
    if let Some(diagnostics) = public_diagnostics(details) {
        record["error"]["details"] = diagnostics;
    }
    record
}

/// 受控上游 token 的字节上限,与 `^[A-Za-z0-9_.:-]{1,64}$` 一致。
const UPSTREAM_TOKEN_BYTES: usize = 64;

/// 受控短 token:非空、至多 64 字节、只含 ASCII 字母数字与 `_.:-`。
fn upstream_token(token: &str) -> bool {
    !token.is_empty()
        && token.len() <= UPSTREAM_TOKEN_BYTES
        && token
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'.' | b':' | b'-'))
}

/// 失败记录旁允许落盘的唯一诊断形状:`{"upstream":{"type":<合法 token>}}`。
///
/// 错误可以带不止一种详情:上游对一次失败响应的自报 token 值得保留——它让宿主
/// 能区分同一 `code` 的两次失败——而 2xx 非 SSE 的 `{status, code?}` 只是本 SDK
/// 如何读到一个响应体的私有协议状态。因此这里只接受一个键的 `upstream`、其内又
/// 只有一个 `type`,且值必须是受控 token;其它键集或字段类型、空块、任何散文都
/// 整体拒绝,返回 `None` 让记录保持原来的 code-only 形状,绝不写空对象。拒绝而不是
/// 修补,是因为被这层改写过的诊断就不再是上游说的那句话了。
///
/// 上游散文无法可靠脱敏(网关可能把请求正文回显进 `error.message`),512 字节截断
/// 不是脱敏,分类也从不读它,所以它不进入持久事实;token 是受控 ASCII 形状,结构上
/// 不携带会话材料,持久化它的记录因此不触发材料 read 授权。
///
/// 调用方把本函数当作写入前的唯一门,生产者无法扩大落盘字段;持久过的 details
/// 原样通过,恢复因此可以按记录重放它。
pub(crate) fn public_diagnostics(details: Option<&Value>) -> Option<Value> {
    let details = details?.as_object()?;
    if details.len() != 1 {
        return None;
    }
    let upstream = details.get("upstream")?.as_object()?;
    if upstream.len() != 1 {
        return None;
    }
    let token = upstream.get("type")?.as_str()?;
    upstream_token(token).then(|| json!({"upstream": {"type": token}}))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn validated_blocks_and_attempt_are_independent_owned_values() {
        let mut source = json!({"text":"answer","stop":"stop","blocks":[
            {"type":"reasoning","text":"why"},{"type":"text","text":"answer"}
        ]});
        let mut validated = validate(Some(source.clone())).unwrap();
        let attempt = succeeded_attempt(&validated, Some("original-start"));
        source["blocks"][0]["text"] = json!("source changed");
        validated["blocks"][1]["text"] = json!("result changed");
        assert_eq!(
            attempt["blocks"],
            json!([
                {"type":"reasoning","text":"why"},{"type":"text","text":"answer"}
            ])
        );
        assert_eq!(attempt["startedAt"], "original-start");
    }

    #[test]
    fn explicit_invalid_blocks_are_nonretryable_and_known_stops_still_validate() {
        for blocks in [
            Value::Null,
            json!({}),
            json!([{"type":"text","text":"wrong"}]),
        ] {
            let error =
                validate(Some(json!({"text":"answer","stop":"stop","blocks":blocks}))).unwrap_err();
            assert_eq!(error, Error::model("invalid-stream", false));
        }
        for stop in STOP_VALUES {
            let result = validate(Some(json!({"text":"answer","stop":stop}))).unwrap();
            assert_eq!(result["blocks"], json!([{"type":"text","text":"answer"}]));
            assert_eq!(result["stop"], stop);
        }
    }

    #[test]
    fn helper_without_blocks_synthesizes_only_nonempty_real_text() {
        for text in ["answer", ""] {
            let attempt = succeeded_attempt(&json!({"text":text,"stop":"stop"}), None);
            assert_eq!(attempt["blocks"], text_blocks(text));
        }
    }

    /// 只有 `{"upstream":{"type":<合法 token>}}` 通过这道门,且原样通过。
    #[test]
    fn the_token_block_is_the_only_accepted_diagnostic() {
        let token = json!({"upstream": {"type": "api_error"}});
        assert_eq!(public_diagnostics(Some(&token)), Some(token.clone()));
        // 持久过的值再次通过门时不变,恢复因此可以重放它。
        let persisted = public_diagnostics(Some(&token)).unwrap();
        assert_eq!(
            public_diagnostics(Some(&persisted)),
            Some(persisted.clone())
        );
        for accepted in ["a", "A1._:-", &"x".repeat(64)] {
            let details = json!({"upstream": {"type": accepted}});
            assert_eq!(
                public_diagnostics(Some(&details)),
                Some(details.clone()),
                "{accepted:?}"
            );
        }
    }

    /// 其它键、其它形状、非法 token 与空块都整体拒绝,不修补、不写空对象。
    #[test]
    fn every_other_shape_is_rejected_whole() {
        let long = "x".repeat(65);
        for rejected in [
            json!(null),
            json!(false),
            json!("text"),
            json!([{"upstream": {"type": "api_error"}}]),
            json!(42),
            json!({}),
            json!({"upstream": {}}),
            json!({"upstream": {"type": ""}}),
            json!({"upstream": {"type": 7}}),
            json!({"upstream": {"type": null}}),
            json!({"upstream": {"type": long}}),
            json!({"upstream": {"type": "weird error"}}),
            json!({"upstream": {"type": "bad/token"}}),
            json!({"upstream": {"type": "a\nb"}}),
            // 上游散文不进入持久事实:带 message/truncated 的块整块拒绝。
            json!({"upstream": {"type": "api_error", "message": "secret"}}),
            json!({"upstream": {"message": "secret"}}),
            json!({"upstream": {"type": "api_error", "truncated": true}}),
            // 私有协议诊断:2xx 非 SSE 的 {status, code?} 与任何额外键。
            json!({"status": 200}),
            json!({"status": 200, "code": "x"}),
            json!({"upstream": {"type": "api_error"}, "status": 200}),
            json!({"upstream": {"type": "api_error"}, "constraint": "material-read"}),
        ] {
            assert_eq!(public_diagnostics(Some(&rejected)), None, "{rejected}");
        }
        assert_eq!(public_diagnostics(None), None);
    }

    /// 失败 attempt 在 `code` 旁写同一份诊断;没有诊断时保持 code-only 形状。
    #[test]
    fn a_failed_attempt_writes_only_an_accepted_diagnostic() {
        let diagnosed = failed_attempt(
            "model-error",
            Some("started"),
            Some(&json!({"upstream": {"type": "api_error"}})),
        );
        assert_eq!(
            diagnosed["error"],
            json!({"code": "model-error", "details": {"upstream": {"type": "api_error"}}})
        );
        assert_eq!(
            (
                diagnosed["number"].as_u64(),
                diagnosed["startedAt"].as_str()
            ),
            (Some(1), Some("started"))
        );
        let plain = failed_attempt("transport", None, None);
        assert_eq!(plain["error"], json!({"code": "transport"}));
        let private = failed_attempt("invalid-stream", None, Some(&json!({"status": 200})));
        assert_eq!(private["error"], json!({"code": "invalid-stream"}));
        for record in [diagnosed, plain, private] {
            assert!(record.get("details").is_none(), "诊断只在 error 里");
            assert!(record["finishedAt"].is_string());
        }
    }
}

/// 一个从未确认停止结果的 pending attempt 的收尾记录。
///
/// cancel/close 在等待上限后停止等待:被放弃的模型调用不能永远 pending,
/// 输入保持它已保存的决定(或可恢复检查点),只有 attempt 的结果记为未知。
pub(crate) fn stopped_unknown_attempt(attempt: &Value) -> Value {
    let mut record = attempt.clone();
    record["status"] = json!("failed");
    record["error"] = json!({"code": "stop-unknown"});
    record["finishedAt"] = json!(now());
    record
}

/// 同轮原位打断失效并排空后的旧 attempt 终态记录;保留原计量与确认字段。
pub(crate) fn cancelled_attempt_at(attempt: &Value, finished_at: &str) -> Value {
    let mut record = attempt.clone();
    record["status"] = json!("cancelled");
    record["finishedAt"] = json!(finished_at);
    record
}
