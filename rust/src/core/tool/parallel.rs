//! 有界普通工具组：原序准备、整组派发登记、同组等待与原序配对。
//!
//! future 由原驱动任务持有，取消时整组 drop；不创建脱离驱动的任务。

use std::sync::Arc;

use futures_util::future::join_all;
use serde_json::{Value, json};

use super::{arguments, batch, dispatch, receipt};
use crate::definitions::ToolDefinition;
use crate::errors::{Error, Result};
use crate::session::{Session, Submission};
use crate::util::{expired, remaining};

/// 准备与授权只产生内存结果；组内后项不得先提交回执。
enum Prepared {
    Ready(Arc<ToolDefinition>, Value),
    /// code、已知快照、可保存的诊断。
    Rejected(String, Option<Value>, Option<Value>),
    Failed(String, Option<Value>),
    Unavailable(Value),
}

/// 消费已持久声明的批次；系统名称各自构成一个串行边界。
pub(super) async fn run(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &batch::Batch<'_>,
    calls: &[Value],
) -> Result<batch::Flow> {
    let width = usize::try_from(session.channel().max_concurrent_tools().unwrap_or(1))
        .unwrap_or(usize::MAX);
    let mut offset = 0;
    while offset < calls.len() {
        if !dispatch_allowed(session, submission, record, batch)? {
            return Ok(batch::Flow::Stopped);
        }
        if barrier(&calls[offset]) {
            let call = &calls[offset];
            if batch::oversized(call) {
                batch::reject(
                    session,
                    record,
                    batch,
                    call,
                    "tool-arguments-too-large",
                    None,
                )?;
            } else {
                match batch::run_one(session, submission, record, batch, call).await? {
                    batch::Flow::Continue => {}
                    flow => return Ok(flow),
                }
            }
            offset += 1;
            continue;
        }
        let count = calls[offset..]
            .iter()
            .take(width)
            .take_while(|call| !barrier(call))
            .count();
        let group = &calls[offset..offset + count];
        match run_group(
            session,
            submission,
            record,
            batch,
            group,
            &calls[offset + count..],
        )
        .await?
        {
            batch::Flow::Continue => offset += count,
            flow => return Ok(flow),
        }
    }
    Ok(batch::Flow::Continue)
}

fn barrier(call: &Value) -> bool {
    let name = call["name"].as_str().unwrap_or_default();
    name == "read_artifact" || crate::core::conversation::delegation::is_system_tool(name)
}

async fn run_group(
    session: &Arc<Session>,
    submission: &Submission,
    record: &Value,
    batch: &batch::Batch<'_>,
    calls: &[Value],
    later: &[Value],
) -> Result<batch::Flow> {
    let mut prepared = Vec::with_capacity(calls.len());
    for call in calls {
        if !dispatch_allowed(session, submission, record, batch)? {
            return Ok(batch::Flow::Stopped);
        }
        let entry = prepare(session, batch, call);
        // 授权/parse 回调可能同步取消输入；已保存的停止决定优先。
        if !dispatch_allowed(session, submission, record, batch)? {
            return Ok(batch::Flow::Stopped);
        }
        match entry? {
            Prepared::Unavailable(value) => {
                prepared.push(Prepared::Unavailable(value));
                for (index, call) in calls.iter().enumerate() {
                    match prepared.get(index) {
                        Some(Prepared::Rejected(code, value, details)) => {
                            batch::reject_prepared(
                                session,
                                record,
                                batch,
                                call,
                                code,
                                value.as_ref(),
                                details.as_ref(),
                            )?;
                        }
                        Some(Prepared::Failed(code, details)) => {
                            batch::fail(
                                session,
                                record,
                                batch,
                                call,
                                code,
                                None,
                                details.as_ref(),
                            )?;
                        }
                        entry => {
                            let value = match entry {
                                Some(Prepared::Ready(_, value) | Prepared::Unavailable(value)) => {
                                    Some(value)
                                }
                                _ => None,
                            };
                            batch::reject_prepared(
                                session,
                                record,
                                batch,
                                call,
                                "authorization-unavailable",
                                value,
                                None,
                            )?;
                        }
                    }
                }
                for call in later {
                    batch::reject(
                        session,
                        record,
                        batch,
                        call,
                        "authorization-unavailable",
                        None,
                    )?;
                }
                return Err(Error::new("authorization-unavailable", 503));
            }
            entry => prepared.push(entry),
        }
    }
    let ready = calls
        .iter()
        .zip(&prepared)
        .filter_map(|(call, entry)| match entry {
            Prepared::Ready(definition, value) => {
                Some((call, value, definition.sources.as_slice()))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    if !receipt::start_group(
        session,
        &submission.request_id,
        record["deadlineAt"].as_str(),
        &ready,
        batch.qualification.as_deref(),
    )? {
        return Ok(batch::Flow::Stopped);
    }
    // 每个 async 块在首次 poll 时才调用宿主 execute，并在此前重新检查停止。
    // 因此第一个同步 execute 重入取消时，后续 future 不会启动处理器。
    let waits = calls.iter().zip(&prepared).map(|(call, entry)| async move {
        let Prepared::Ready(definition, value) = entry else {
            return Ok(None);
        };
        if !dispatch_allowed(session, submission, record, batch)? {
            return Ok(None);
        }
        let context =
            dispatch::tool_context(session, batch.target, batch.turn, record, call, value);
        let _activity = session.track_tool(call["callRef"].as_str().unwrap_or_default());
        Ok(Some((definition.execute)(context).await))
    });
    let outcomes: Vec<Result<Option<Result<Value>>>> = tokio::select! {
        biased;
        () = crate::core::execution::qualification::cancelled(batch.qualification.as_deref()) => return Ok(batch::Flow::Stopped),
        () = submission.cancelled() => return Ok(batch::Flow::Stopped),
        _ = expire(record["deadlineAt"].as_str()) => return Err(Error::deadline()),
        outcomes = join_all(waits) => outcomes,
    };
    if !dispatch_allowed(session, submission, record, batch)? {
        return Ok(batch::Flow::Stopped);
    }
    for ((call, entry), outcome) in calls.iter().zip(&prepared).zip(outcomes) {
        if !dispatch_allowed(session, submission, record, batch)? {
            return Ok(batch::Flow::Stopped);
        }
        match entry {
            Prepared::Rejected(code, value, details) => {
                batch::reject_prepared(
                    session,
                    record,
                    batch,
                    call,
                    code,
                    value.as_ref(),
                    details.as_ref(),
                )?;
            }
            Prepared::Failed(code, details) => {
                batch::fail(session, record, batch, call, code, None, details.as_ref())?
            }
            Prepared::Unavailable(_) => {
                unreachable!("authorization unknown closes the entire batch before dispatch")
            }
            Prepared::Ready(definition, _) => match outcome? {
                Some(Ok(value)) => {
                    batch::settle(session, record, batch, call, Some(definition), value)?
                }
                Some(Err(error)) => batch::fail(
                    session,
                    record,
                    batch,
                    call,
                    &error.code,
                    None,
                    error.details.as_ref(),
                )?,
                None => return Ok(batch::Flow::Stopped),
            },
        }
    }
    Ok(batch::Flow::Continue)
}

fn prepare(session: &Session, batch: &batch::Batch<'_>, call: &Value) -> Result<Prepared> {
    if batch::oversized(call) {
        return Ok(Prepared::Rejected(
            "tool-arguments-too-large".into(),
            None,
            None,
        ));
    }
    let name = call["name"].as_str().unwrap_or_default();
    let Some(definition) = batch.tools.iter().find(|tool| tool.name == name) else {
        return Ok(Prepared::Rejected(
            "tool-not-allowed".into(),
            None,
            Some(batch::conversation_tools(session, batch.target, call)),
        ));
    };
    let value = match arguments::prepare(
        call["arguments"].as_str().unwrap_or_default(),
        &definition.parameters,
        definition.parse.as_ref(),
    ) {
        Ok(value) => value,
        Err(error) => {
            return Ok(Prepared::Failed(
                error.code,
                receipt::saved_details(error.details.as_ref()).cloned(),
            ));
        }
    };
    if batch::over_stored_limit(&value) {
        return Ok(Prepared::Rejected(
            "tool-arguments-too-large".into(),
            None,
            None,
        ));
    }
    crate::core::execution::qualification::check(session, batch.qualification.as_deref())?;
    let tool = json!({"name": name, "arguments": value});
    match dispatch::authorize(session, "execute", tool, &definition.sources) {
        Ok(()) => Ok(Prepared::Ready(Arc::clone(definition), value)),
        Err(error) if error.code == "forbidden" => {
            Ok(Prepared::Rejected(error.code, Some(value), None))
        }
        Err(error) if error.code == "authorization-unavailable" => Ok(Prepared::Unavailable(value)),
        Err(error) => Err(error),
    }
}

/// 沿用输入的原期限；不创建组级期限或第二停止所有者。
fn dispatch_allowed(
    session: &Session,
    submission: &Submission,
    record: &Value,
    batch: &batch::Batch<'_>,
) -> Result<bool> {
    crate::core::execution::qualification::check(session, batch.qualification.as_deref())?;
    if session.closing() || session.input_settled(&submission.request_id) {
        return Ok(false);
    }
    if expired(record["deadlineAt"].as_str()) {
        return Err(Error::deadline());
    }
    Ok(true)
}

async fn expire(deadline: Option<&str>) {
    match deadline {
        Some(deadline) => tokio::time::sleep(remaining(deadline)).await,
        None => std::future::pending::<()>().await,
    }
}
