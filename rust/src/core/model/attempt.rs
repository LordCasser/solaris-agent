//! 单次模型尝试:一次协议发送,消费到它的 result 事件。

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::util::{now, remaining};

const STOP_VALUES: [&str; 3] = ["stop", "tools", "length"];

/// 用冻结 payload 发送恰好一次并返回 result 事件。
///
/// delta/usage 事件在最小闭环里没有投影面,消费但不检查;协议失败转成
/// [`Error`] 交给上层决定持久失败记录。已声明的期限约束等待:到期即停止
/// 消费(流被丢弃,远端连接随之关闭),并以 `deadline` 结算。
pub(crate) async fn run_attempt(
    protocol: &dyn Protocol,
    provider: &Value,
    request: &Value,
    secret: &str,
    deadline: Option<&str>,
) -> Result<Value> {
    let mut payload = json!({
        "model": request["wireModel"],
        "messages": request["messages"],
        "maxOutputTokens": request["maxOutputTokens"],
    });
    if let Some(tools) = request.get("tools") {
        payload["tools"] = tools.clone();
    }
    let outgoing = json!({"provider": provider, "payload": payload, "secret": secret});
    let attempt = async {
        let mut events = protocol.stream(outgoing).await?;
        let mut result = None;
        while let Some(event) = events.next().await {
            let event = event?;
            if event["type"] == "result" {
                result = Some(event);
            }
        }
        validate(result)
    };
    match deadline {
        Some(deadline) => match tokio::time::timeout(remaining(deadline), attempt).await {
            Ok(outcome) => outcome,
            Err(_elapsed) => Err(Error::deadline()),
        },
        None => attempt.await,
    }
}

/// result 事件必须带文本与已知停止原因。
fn validate(result: Option<Value>) -> Result<Value> {
    let invalid = || Error::model("invalid-stream", false);
    let result = result.ok_or_else(invalid)?;
    if !result["text"].is_string() {
        return Err(invalid());
    }
    if !STOP_VALUES.contains(&result["stop"].as_str().unwrap_or_default()) {
        return Err(invalid());
    }
    Ok(result)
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
        "stop": result["stop"],
        "finishedAt": now(),
    });
    if let Some(started_at) = started_at {
        record["startedAt"] = json!(started_at);
    }
    if let Some(usage) = result.get("usage") {
        record["usage"] = usage.clone();
    }
    record
}

/// 失败 attempt 的持久记录;开始时间沿用其 pending 登记。
pub(crate) fn failed_attempt(code: &str, started_at: Option<&str>) -> Value {
    let mut record =
        json!({"number": 1, "status": "failed", "error": {"code": code}, "finishedAt": now()});
    if let Some(started_at) = started_at {
        record["startedAt"] = json!(started_at);
    }
    record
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
