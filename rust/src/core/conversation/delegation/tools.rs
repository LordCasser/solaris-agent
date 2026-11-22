//! 委派系统工具的派发入口:授权、参数校验与四个保留名的路由。
//!
//! 与普通用户工具同一"证据—投影—配对"链:调用终态与配对回执同批提交,
//! 失败回执不终止对话。以下失败属于整个输入或存储本身,沿原执行链传播,
//! 不降级为单工具回执:deadline、authorization-unavailable、corrupt-session、
//! storage-failed、session-closed;`model-limit` 是发送方 conversation 耗尽
//! 自己的 channel 额度,必须让调查失败整输入或让 child 以自己的失败终态收尾,
//! 而不是记成一次普通工具失败继续跑。

use std::sync::Arc;

use serde_json::{Value, json};

use super::{child, message, observe, receipts, specs, wait_graph};
use crate::core::execution::qualification::{self, Qualification};
use crate::core::tool::{Flow, arguments, dispatch};
use crate::errors::{Error, Result};
use crate::session::{Session, Submission, Target};

/// 这些 code 属于输入或存储本身:上抛而不是写失败回执。
const PASSTHROUGH: [&str; 6] = [
    "deadline",
    "authorization-unavailable",
    "corrupt-session",
    "storage-failed",
    "session-closed",
    "model-limit",
];

/// 一次系统调用的执行结果。
enum Handled {
    /// 回执、随回执同批提交的变更、落盘后要启动的 child 驱动任务。
    Value(message::Receipt, Vec<Value>, Option<String>),
    /// 停止信号在等待中生效:不写回执,由停止批闭合未配对调用。
    Stopped,
}

/// 执行一个委派系统调用;`Flow::Stopped` 表示停止信号已生效,不做收尾写入。
pub(crate) async fn run_tool(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    turn: &str,
    call: &Value,
    qualification: Option<Arc<dyn Qualification>>,
) -> Result<Flow> {
    let owned_qualification = qualification;
    let qualification = owned_qualification.as_deref();
    let name = call["name"].as_str().unwrap_or_default();
    let Some(spec) = specs::spec_of(name) else {
        return Err(Error::new("tool-not-allowed", 400));
    };
    let parse = || {
        let prepared = arguments::prepare(
            call["arguments"].as_str().unwrap_or_default(),
            &spec["parameters"],
            None,
        )?;
        declared_only(&prepared, &spec["parameters"])?;
        Ok::<_, Error>(prepared)
    };
    let (parsed, plan) = if name == "conversation_message" {
        match parse().and_then(|args| {
            Ok((
                message::prepare_message(session, target, record, &args)?,
                args,
            ))
        }) {
            Ok((plan, args)) => (Some(args), plan),
            Err(error) if PASSTHROUGH.contains(&error.code.as_str()) => return Err(error),
            Err(error) => {
                receipts::fail(session, target, record, call, turn, &error, qualification)?;
                return Ok(Flow::Continue);
            }
        }
    } else {
        (None, None)
    };
    let tool = json!({"name": name, "arguments": call["arguments"]});
    let authorized = dispatch::authorize(session, "execute", tool, &[]);
    qualification::check(session, qualification)?;
    match authorized {
        Ok(()) => {}
        Err(error) if error.code == "forbidden" => {
            receipts::reject(
                session,
                target,
                record,
                call,
                turn,
                "forbidden",
                qualification,
            )?;
            return Ok(Flow::Continue);
        }
        Err(error) => return Err(error),
    }
    let prepared = match parsed.map_or_else(parse, Ok) {
        Ok(prepared) => prepared,
        Err(error) => {
            receipts::fail(session, target, record, call, turn, &error, qualification)?;
            return Ok(Flow::Continue);
        }
    };
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(Flow::Stopped);
    }
    if crate::util::expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    // observe 只在实际接纳等待时登记 running；snapshot 不产生可续等事实。
    if name != "conversation_observe"
        && session
            .call(call["callRef"].as_str().unwrap_or_default())
            .is_some_and(|value| value["dispatchStarted"].as_bool() == Some(false))
    {
        crate::core::tool::receipt::open_running(
            session,
            call,
            record,
            turn,
            Some(&prepared),
            None,
            qualification,
        )?;
    }
    let handled = match {
        let _activity = session.track_tool(call["callRef"].as_str().unwrap_or_default());
        handle(
            session,
            submission,
            record,
            target,
            turn,
            call,
            &prepared,
            qualification,
            plan,
        )
        .await
    } {
        Ok(handled) => handled,
        Err(error) if PASSTHROUGH.contains(&error.code.as_str()) => return Err(error),
        Err(error) => {
            receipts::fail(session, target, record, call, turn, &error, qualification)?;
            return Ok(Flow::Continue);
        }
    };
    let Handled::Value(receipt, staged, spawn) = handled else {
        return Ok(Flow::Stopped);
    };
    let committed = receipts::succeed(
        session,
        target,
        record,
        call,
        turn,
        &prepared,
        &receipt.value,
        receipt.sources.as_deref(),
        &staged,
        qualification,
    );
    if let Err(error) = committed {
        if error.code == "cancelled" {
            return Ok(Flow::Stopped);
        }
        if error.code != "target-finished" {
            return Err(error);
        }
        receipts::fail(session, target, record, call, turn, &error, qualification)?;
        return Ok(Flow::Continue);
    }
    // 接纳已提交的 send 唤醒挂起的 observe:后者只重读收件事实,接收方仍在自己
    // 的批次边界消费;拒绝/失败的 send 到不了这里,不通知也不会唤醒任何人。
    if name == "conversation_message" && prepared["mode"] == "send" {
        wait_graph::notify(session);
    }
    if let Some(key) = spawn {
        child::spawn(session, record, &key, owned_qualification.clone());
    }
    Ok(Flow::Continue)
}

/// 四个保留名的实际执行。
async fn handle(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    target: Target<'_>,
    turn: &str,
    call: &Value,
    prepared: &Value,
    qualification: Option<&dyn Qualification>,
    plan: Option<message::SendPlan>,
) -> Result<Handled> {
    match call["name"].as_str().unwrap_or_default() {
        "conversation_create" => {
            let created = child::create(session, record, target, prepared)?;
            let spawn =
                (session.lock().child(&created.key).is_none()).then_some(created.key.clone());
            Ok(Handled::Value(
                message::Receipt {
                    value: created.value,
                    sources: None,
                },
                created.staged,
                spawn,
            ))
        }
        "conversation_observe" => {
            let value = observe::run(
                session,
                submission,
                record,
                target,
                call,
                turn,
                prepared,
                qualification,
            )
            .await?;
            Ok(match value {
                Some(value) => Handled::Value(
                    message::Receipt {
                        value,
                        sources: None,
                    },
                    Vec::new(),
                    None,
                ),
                None => Handled::Stopped,
            })
        }
        "conversation_cancel" => Ok(Handled::Value(
            message::Receipt {
                value: child::cancel(session, record, prepared, qualification)?,
                sources: None,
            },
            Vec::new(),
            None,
        )),
        _ => {
            let (value, staged) = message::run(
                session,
                submission,
                record,
                target,
                call,
                prepared,
                qualification,
                plan,
            )
            .await?;
            Ok(match value {
                Some(value) => Handled::Value(value, staged, None),
                None => Handled::Stopped,
            })
        }
    }
}

/// 工具参数禁止未声明字段。
fn declared_only(prepared: &Value, parameters: &Value) -> Result<()> {
    let Some(fields) = prepared.as_object() else {
        return Ok(());
    };
    let declared = parameters["properties"]
        .as_object()
        .cloned()
        .unwrap_or_default();
    if let Some(key) = fields.keys().find(|key| !declared.contains_key(*key)) {
        return Err(Error::new("invalid-arguments", 400).with_details(json!({
            "constraint": "arguments",
            "field": crate::core::tool::arguments::argument_field("$", key),
            "expected": "schema",
        })));
    }
    Ok(())
}
