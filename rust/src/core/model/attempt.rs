//! 单次模型尝试:一次协议发送,消费到它的 result 事件。

use futures_util::StreamExt;
use serde_json::{Value, json};

use crate::errors::{Error, Result};
use crate::llm::Protocol;
use crate::util::{now, remaining};

const STOP_VALUES: [&str; 3] = ["stop", "tools", "length"];

/// 用冻结 payload 发送恰好一次并返回 result 事件。
///
/// usage/result 事件的计量保存到本次观测句柄;协议失败转成
/// [`Error`] 交给 Session 在原终态批冻结已观测值。已声明的期限约束等待:到期即停止
/// 消费(流被丢弃,远端连接随之关闭),并以 `deadline` 结算。
pub(crate) async fn run_attempt(
    protocol: &dyn Protocol,
    provider: &Value,
    request: &Value,
    secret: &str,
    deadline: Option<&str>,
    observations: super::observation::Observations,
) -> Result<Value> {
    let _dispatch = super::observation::DispatchGuard(observations.clone());
    {
        let mut observation = super::observation::lock(&observations);
        if !observation.frozen {
            observation.active = true;
        }
    }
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
            match event["type"].as_str() {
                Some("usage" | "result") => {
                    super::observation::lock(&observations).observe(&event)?;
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
pub(crate) fn failed_attempt(code: &str, started_at: Option<&str>) -> Value {
    let mut record =
        json!({"number": 1, "status": "failed", "error": {"code": code}, "finishedAt": now()});
    if let Some(started_at) = started_at {
        record["startedAt"] = json!(started_at);
    }
    record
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
