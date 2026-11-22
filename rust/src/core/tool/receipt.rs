//! 工具回执:调用终态与 tool 消息同批配对提交。
//!
//! 一个批次提交进它的目标对话(主 conversation、隔离调查或委派 child):调用
//! 记录是 session 级事实,消息只进入所属对话,因此调查历史不会混入公开消息面。
//! 调用在进入 `execute` 之前是否已经登记为 running 由它声明的 replay 决定:
//! `unsafe` 在派发前先登记,`safe` 只在真正进入 `execute` 的那一刻登记;此后
//! 两档同形——已派发、结果未知、材料保留。登记若发现记录已是终态,返回 false,
//! 调用方不得进入 `execute`,也不得把 `not-executed` 改写成已派发。
//! 超大参数(序列化 >64KB)只在内容寻址 artifact 里存一份全文:assistant 消息、
//! call 记录与快照都携带 `argumentsRef`/`preparedRef` 标记(与工具证据同一
//! 机制,可经 read_artifact 读回);序列化 >1MiB 的参数在派发前拒绝,外部动作
//! 不先于持久预算发生。

use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, LazyLock, Mutex};

use serde_json::{Value, json};
use sha2::{Digest, Sha256};

use crate::core::conversation::append_messages;
use crate::core::execution::qualification::{self, Qualification};
use crate::session::{Session, SessionState, Target, change};
use crate::util::expired;

/// 参数原文内联上限:超过则引用化,全文唯一存放处是 artifact。
pub(crate) const ARGUMENTS_INLINE_LIMIT: usize = 64 * 1024;
/// 派发前的参数字节上限:超过即拒绝(`tool-arguments-too-large`),不执行。
pub(crate) const ARGUMENTS_MAX_BYTES: usize = 1024 * 1024;

/// call 记录在日志里的变更 id。
pub(crate) fn call_id(call: &Value) -> String {
    format!("call:{}", call["callRef"].as_str().unwrap_or_default())
}

const CONTINUATION_KEYS: [&str; 4] = ["p1", "kind", "bytes", "digest"];

/// 解析一条 call 记录上的 `continuation` 关联对象。
///
/// 出现时必须正好是 `p1`、`kind`、`bytes`、`digest`:
/// `p1.` 加 64 位小写十六进制,种类只取 `evidence` 或 `projection`,字节数是
/// 非负安全整数,摘要是 64 位小写十六进制。任何其他形状都是损坏的会话。
pub(crate) fn parse_continuation(
    continuation: &Value,
) -> crate::errors::Result<super::evidence::Continuation> {
    let invalid = || crate::errors::Error::new("corrupt-session", 503);
    let Some(fields) = continuation.as_object() else {
        return Err(invalid());
    };
    if fields.len() != CONTINUATION_KEYS.len()
        || CONTINUATION_KEYS
            .iter()
            .any(|key| !fields.contains_key(*key))
    {
        return Err(invalid());
    }
    let locator = fields["p1"].as_str().unwrap_or_default();
    let digest = fields["digest"].as_str().unwrap_or_default();
    if !super::evidence::is_continuation_ref(locator) || !super::evidence::is_artifact_ref(digest) {
        return Err(invalid());
    }
    let kind = match fields["kind"].as_str() {
        Some("evidence") => super::evidence::ContinuationKind::Evidence,
        Some("projection") => super::evidence::ContinuationKind::Projection,
        _ => return Err(invalid()),
    };
    let Some(bytes) = safe_integer(&fields["bytes"]) else {
        return Err(invalid());
    };
    Ok(super::evidence::Continuation {
        p1: locator.to_owned(),
        kind,
        bytes,
        digest: digest.to_owned(),
    })
}

/// 读取或重放一条 call 记录上的成功页生产者定位。
///
/// 字段缺省保持旧语义。出现时必须是非空、不含空白的字符串,不得自指,
/// 且只能出现在 `read_artifact` 的 `succeeded` 记录上。
pub(crate) fn checked_producer_call_ref(record: &Value) -> crate::errors::Result<()> {
    let Some(producer) = record.get("producerCallRef") else {
        return Ok(());
    };
    let invalid = || crate::errors::Error::new("corrupt-session", 503);
    let Some(producer) = producer.as_str() else {
        return Err(invalid());
    };
    if producer.is_empty() || producer.chars().any(char::is_whitespace) {
        return Err(invalid());
    }
    let call_ref = record["callRef"].as_str().unwrap_or_default();
    if producer == call_ref {
        return Err(invalid());
    }
    if record["name"].as_str() != Some("read_artifact")
        || record["status"].as_str() != Some("succeeded")
    {
        return Err(invalid());
    }
    Ok(())
}

/// 读取或重放一条 call 记录上的召回辅助请求引用(`recallRequestRef`)。
///
/// 字段缺省保持旧语义。出现时必须是非空、不含空白的字符串,且只能出现在
/// `recall` 的 `succeeded` 记录上。
pub(crate) fn checked_recall_request_ref(record: &Value) -> crate::errors::Result<()> {
    let Some(recall_ref) = record.get("recallRequestRef") else {
        return Ok(());
    };
    let invalid = || crate::errors::Error::new("corrupt-session", 503);
    let Some(recall_ref) = recall_ref.as_str() else {
        return Err(invalid());
    };
    if recall_ref.is_empty() || recall_ref.chars().any(char::is_whitespace) {
        return Err(invalid());
    }
    if record["name"].as_str() != Some("recall") || record["status"].as_str() != Some("succeeded") {
        return Err(invalid());
    }
    Ok(())
}

/// 读取或重放一条 call 记录上的延迟目录候选替换(`discovery`)。
///
/// 字段缺省保持旧语义。出现时只能出现在 `search_tools` 的 `succeeded` 记录上,
/// 形状必须是 `{requestRef, candidates}`,每条候选为 `{name, fingerprint}`。
pub(crate) fn checked_discovery(record: &Value) -> crate::errors::Result<()> {
    let Some(discovery) = record.get("discovery") else {
        return Ok(());
    };
    let invalid = || crate::errors::Error::new("corrupt-session", 503);
    if record["name"].as_str() != Some(super::discovery::SEARCH_TOOL_NAME)
        || record["status"].as_str() != Some("succeeded")
    {
        return Err(invalid());
    }
    let Some(fields) = discovery.as_object() else {
        return Err(invalid());
    };
    if fields.len() != 2 || !fields.contains_key("requestRef") || !fields.contains_key("candidates")
    {
        return Err(invalid());
    }
    let Some(request_ref) = fields["requestRef"].as_str() else {
        return Err(invalid());
    };
    if request_ref.is_empty() || request_ref.chars().any(char::is_whitespace) {
        return Err(invalid());
    }
    let Some(candidates) = fields["candidates"].as_array() else {
        return Err(invalid());
    };
    for item in candidates {
        let Some(object) = item.as_object() else {
            return Err(invalid());
        };
        if object.len() != 2 || !object.contains_key("name") || !object.contains_key("fingerprint")
        {
            return Err(invalid());
        }
        let Some(name) = object["name"].as_str() else {
            return Err(invalid());
        };
        if name.is_empty() || name.chars().any(char::is_whitespace) {
            return Err(invalid());
        }
        let Some(fingerprint) = object["fingerprint"].as_str() else {
            return Err(invalid());
        };
        if !super::discovery::is_sha256_hex(fingerprint) {
            return Err(invalid());
        }
    }
    Ok(())
}

/// 读取或重放一条 call 记录上的系统技能搜索命中(`skillHits`)。
///
/// 字段缺省保持旧语义。出现时只能出现在 `search_skills` 的 `succeeded` 记录上,
/// 形状必须是 `{id, description, whenToUse}` 对象数组。
pub(crate) fn checked_skill_hits(record: &Value) -> crate::errors::Result<()> {
    let Some(hits) = record.get("skillHits") else {
        return Ok(());
    };
    let invalid = || crate::errors::Error::new("corrupt-session", 503);
    if record["name"].as_str() != Some(super::skill_tools::SEARCH_SKILLS_NAME)
        || record["status"].as_str() != Some("succeeded")
    {
        return Err(invalid());
    }
    let Some(items) = hits.as_array() else {
        return Err(invalid());
    };
    for item in items {
        super::skill_tools::SkillMeta::from_value(item)?;
    }
    Ok(())
}

/// 读取或重放一条 call 记录上的续读/召回/发现相关可选字段(`continuation`、`producerCallRef`、`recallRequestRef`、`discovery` 与 `skillHits`)。
///
/// 各字段缺省均保持旧语义;任一出现且形状或约束不合法均按 `corrupt-session` 拒绝。
pub(crate) fn checked_continuation(record: &Value) -> crate::errors::Result<()> {
    if let Some(continuation) = record.get("continuation") {
        parse_continuation(continuation)?;
    }
    checked_producer_call_ref(record)?;
    checked_recall_request_ref(record)?;
    checked_discovery(record)?;
    checked_skill_hits(record)?;
    Ok(())
}

/// JSON 数字里的非负安全整数。`1.0` 算整数;超过 `2^53 - 1` 的整数不算。
pub(crate) fn safe_integer(value: &Value) -> Option<u64> {
    const MAX_SAFE_INTEGER: u64 = (1 << 53) - 1;
    if let Some(bytes) = value.as_u64() {
        return (bytes <= MAX_SAFE_INTEGER).then_some(bytes);
    }
    let float = value.as_f64()?;
    if !float.is_finite() || float < 0.0 || float.fract() != 0.0 {
        return None;
    }
    let bytes = float as u64;
    (bytes as f64 == float && bytes <= MAX_SAFE_INTEGER).then_some(bytes)
}

/// 落在 call 记录上的稳定短句。details 不写进这句。
pub(crate) fn error_message(code: &str) -> String {
    format!("Tool error: {code}.")
}

/// 非空 JSON object 才是可保存的诊断;空对象和非对象都省略。
pub(crate) fn saved_details(details: Option<&Value>) -> Option<&Value> {
    details.filter(|value| value.as_object().is_some_and(|fields| !fields.is_empty()))
}

/// 模型可见的错误文本。有诊断时是 `{error:{code,message,details}}`,否则仍是短句。
pub(crate) fn error_text(code: &str, details: Option<&Value>) -> String {
    let message = error_message(code);
    let Some(details) = saved_details(details) else {
        return message;
    };
    serde_json::to_string(&json!({"error": {"code": code, "message": message, "details": details}}))
        .unwrap_or(message)
}

/// 一个调用的持久 error 对象。code 是稳定词表,message 保持短句。
pub(crate) fn failure(code: &str, details: Option<&Value>) -> Value {
    let mut failure = json!({"code": code, "message": error_message(code)});
    if let Some(details) = saved_details(details) {
        failure["details"] = crate::util::clone(details);
    }
    failure
}

/// 一个 artifact 负载的引用标记;`key` 是它的引用字段名。
fn marker(data: &[u8], key: &str) -> Value {
    let digest = format!("{:x}", Sha256::digest(data));
    json!({key: digest, "bytes": data.len()})
}

fn serialize_raw(raw: &str) -> Vec<u8> {
    serde_json::to_vec(&json!(raw)).unwrap_or_default()
}

/// 把一个原始参数字符串持久化:内联,或写成 artifact 后引用。
///
/// 标记是字符串形态(它替代的就是一个原始参数字符串)。
pub(crate) fn reference_arguments(raw: &str, directory: &Path) -> crate::errors::Result<Value> {
    let data = serialize_raw(raw);
    if data.len() <= ARGUMENTS_INLINE_LIMIT {
        return Ok(json!(raw));
    }
    let reference = format!("{:x}", Sha256::digest(&data));
    super::evidence::write_artifact(directory, &reference, &data)?;
    Ok(json!(
        serde_json::to_string(&marker(&data, "argumentsRef")).unwrap_or_default()
    ))
}

/// 把一个 prepared 快照持久化:内联,或写成 artifact 后引用。
pub(crate) fn reference_prepared(value: &Value, directory: &Path) -> crate::errors::Result<Value> {
    let data = super::evidence::serialize(value);
    if data.len() <= ARGUMENTS_INLINE_LIMIT {
        return Ok(value.clone());
    }
    let reference = format!("{:x}", Sha256::digest(&data));
    super::evidence::write_artifact(directory, &reference, &data)?;
    Ok(marker(&data, "preparedRef"))
}

/// 承载模型原始 toolCalls 的 assistant 历史条目；正文只来自 caller 已采用的结果。
pub(crate) fn assistant_value(calls: &[Value], response: Option<(&Value, &str)>) -> Value {
    let mut message = json!({
        "role": "assistant",
        "content": "",
        "toolCalls": calls.iter().map(|call| json!({
            "callRef": call["callRef"],
            "id": call["id"],
            "name": call["name"],
            "arguments": call["arguments"],
        })).collect::<Vec<_>>(),
    });
    if let Some((result, reference)) = response {
        message["content"] = result["text"].clone();
        message["blocks"] = result["blocks"].clone();
        message["responseRef"] = json!(reference);
    }
    message
}

/// 一条配对回执 tool 消息;`callId` 是 provider 侧配对 id。
pub(crate) fn tool_value(call: &Value, content: &str, is_error: bool) -> Value {
    json!({
        "role": "tool",
        "callRef": call["callRef"],
        "callId": call["id"],
        "name": call["name"],
        "content": content,
        "isError": is_error,
    })
}

/// 基础 call 记录:模型原始事实,尚未解释;超大原文引用化。
pub(crate) fn new_call(
    call: &Value,
    record: &Value,
    turn: &str,
    directory: &Path,
) -> crate::errors::Result<Value> {
    Ok(json!({
        "callRef": call["callRef"],
        "name": call["name"],
        "rawArguments": reference_arguments(call["arguments"].as_str().unwrap_or_default(), directory)?,
        "prepared": Value::Null,
        "status": "running",
        "turnId": turn,
        "requestId": record["requestId"],
    }))
}

/// 批次或授权层拒绝的 call 记录(未派发)。
pub(crate) fn rejected(
    call: &Value,
    record: &Value,
    turn: &str,
    code: &str,
    details: Option<&Value>,
    directory: &Path,
) -> crate::errors::Result<Value> {
    let mut value = new_call(call, record, turn, directory)?;
    value["status"] = json!("not-executed");
    value["error"] = failure(code, details);
    Ok(value)
}

/// 把本次派发生效的材料写进调用记录:prepared 快照与冻结的 sources。
///
/// 材料来源随调用冻结:后来刷新或删除定义不能改写它已经读过的材料。派发事实
/// 由 [`open_running`] 写下——`unsafe` 在授权前、`safe` 在进入 `execute` 的
/// 那一刻——终态再用这里补齐同一份。`dispatchStarted` 只在原记录是声明占位
/// (false)时翻成 true:这份材料来自一次真的派发。
pub(crate) fn freeze(
    base: &mut Value,
    prepared: Option<&Value>,
    sources: Option<&[String]>,
    directory: &Path,
) -> crate::errors::Result<()> {
    if let Some(prepared) = prepared {
        base["prepared"] = reference_prepared(prepared, directory)?;
    }
    if let Some(sources) = sources {
        base["sources"] = json!(sources);
    }
    // S6 的系统串行边界也可能在声明批里有 false 占位；原调用身份不变。
    if base["dispatchStarted"].as_bool() == Some(false) {
        base["dispatchStarted"] = json!(true);
    }
    Ok(())
}

/// 写下一次派发的模型原始事实、prepared 快照与冻结的 sources。
///
/// 两档在进入 `execute` 之前都靠这一笔支撑收尾,区别只在**什么时候**调用它:
/// 声明 `replay: unsafe` 的调用在授权前就登记,因为重复派发同一个调用在外部
/// 不安全,崩溃留下的必须是"已发出、结果未知";声明 `replay: safe` 的调用在
/// 真正进入 `execute` 的那一刻登记,派发之前什么都不写,崩溃于此之前保持
/// `not-executed`。此后两档同形,停止、取消、期限与崩溃的收尾都读到同一条
/// 已派发事实(见 [`stage_open_closures`])。
///
/// 返回 `true` 才可以进入宿主 `execute`:本次把调用登记为 running,或盘上已经
/// 是同一份 running(含 `unsafe` 重复调用的幂等早退,不追加)。返回 `false`
/// 表示停止、失败或恢复批已经把记录收成终态——保持原状,调用方不得再执行,
/// 也不得覆盖那条终态。`not-executed` 因此仍然只表示从未进入 `execute`。
pub(crate) fn open_running(
    session: &Session,
    call: &Value,
    record: &Value,
    turn: &str,
    prepared: Option<&Value>,
    sources: Option<&[String]>,
    qualification: Option<&dyn Qualification>,
) -> crate::errors::Result<bool> {
    // 会合点在会话锁之外:测试可以在这里把 `commit_stop` 插到状态读取之前。
    // 生产不安装,正常路径的写入次数不变。
    enter_open_running_gate(session);
    qualification::qualified(session, qualification, |state| {
        let directory = crate::core::artifacts_dir(state.journal.path());
        let reference = call["callRef"].as_str().unwrap_or_default();
        let existing = state.calls.get(reference);
        if existing.is_some_and(|value| value["status"] != "running") {
            return Ok(false);
        }
        let mut base = match existing {
            Some(value) => value.clone(),
            None => new_call(call, record, turn, &directory)?,
        };
        freeze(&mut base, prepared, sources, &directory)?;
        if existing == Some(&base) {
            return Ok(true);
        }
        let changes = vec![change(call_id(call), base)];
        state.append(&changes)?;
        state.apply(&changes);
        Ok(true)
    })
}

/// 在调用方已经持有的状态上写入 assistant 声明，以及可选的未派发占位。
///
/// 共享工具额度或显式并行批都在同一次额度检查里写占位，避免另一条任务
/// 在第一次 await 前越过同一份剩余额度。没有占位记录时只入 assistant 事实。
pub(crate) fn stage_declaration(
    state: &mut SessionState,
    target: Target<'_>,
    turn_id: &str,
    calls: &[Value],
    record: Option<&Value>,
    response: Option<(&Value, &str)>,
) -> crate::errors::Result<()> {
    let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
    let directory = crate::core::artifacts_dir(state.journal.path());
    let mut referenced = Vec::with_capacity(calls.len());
    let mut changes = Vec::new();
    for call in calls {
        let mut entry = call.clone();
        entry["arguments"] =
            reference_arguments(call["arguments"].as_str().unwrap_or_default(), &directory)?;
        referenced.push(entry);
        if let Some(record) = record {
            let mut placeholder = new_call(call, record, turn_id, &directory)?;
            placeholder["dispatchStarted"] = json!(false);
            changes.push(change(call_id(call), placeholder));
        }
    }
    append_messages(
        &mut changes,
        &target.record_id(),
        &conversation,
        vec![assistant_value(&referenced, response)],
        turn_id,
    );
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

/// 超额批次：原调用与未执行回执同一批落盘，不留 running 占位。
pub(crate) fn stage_unexecuted(
    state: &mut SessionState,
    target: Target<'_>,
    turn_id: &str,
    record: &Value,
    calls: &[Value],
    code: &str,
    response: Option<(&Value, &str)>,
) -> crate::errors::Result<()> {
    let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
    let directory = crate::core::artifacts_dir(state.journal.path());
    let mut referenced = Vec::with_capacity(calls.len());
    let mut messages = Vec::with_capacity(calls.len() + 1);
    let mut changes = Vec::new();
    for call in calls {
        let mut entry = call.clone();
        entry["arguments"] =
            reference_arguments(call["arguments"].as_str().unwrap_or_default(), &directory)?;
        referenced.push(entry);
        changes.push(change(
            call_id(call),
            rejected(call, record, turn_id, code, None, &directory)?,
        ));
        messages.push(tool_value(call, &error_text(code, None), true));
    }
    messages.insert(0, assistant_value(&referenced, response));
    append_messages(
        &mut changes,
        &target.record_id(),
        &conversation,
        messages,
        turn_id,
    );
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

/// 同一提交保存准派发组全部 prepared 与可能派发事实。停止、关闭或原期限
/// 已生效时零派发；某项已被外部停止批闭合时也不得重新打开该组。
pub(crate) fn start_group(
    session: &Session,
    request_id: &str,
    deadline: Option<&str>,
    prepared: &[(&Value, &Value, &[String])],
    qualification: Option<&dyn Qualification>,
) -> crate::errors::Result<bool> {
    // Read the injected clock outside gate/state.
    if expired(deadline) {
        return Err(crate::errors::Error::deadline());
    }
    qualification::qualified(session, qualification, |state| {
        if session.closing() || state.settled_for(request_id) {
            return Ok(false);
        }
        let directory = crate::core::artifacts_dir(state.journal.path());
        let mut changes = Vec::with_capacity(prepared.len());
        for (call, value, sources) in prepared {
            let reference = call["callRef"].as_str().unwrap_or_default();
            let Some(existing) = state.calls.get(reference) else {
                return Err(corrupt());
            };
            if existing["status"] != "running"
                || existing["dispatchStarted"].as_bool() != Some(false)
            {
                return Ok(false);
            }
            let mut started = existing.clone();
            started["prepared"] = reference_prepared(value, &directory)?;
            // 并行派发的授权来源也随调用冻结,与串行调用同一条规则。
            started["sources"] = json!(sources);
            started["dispatchStarted"] = json!(true);
            changes.push(change(call_id(call), started));
        }
        if !changes.is_empty() {
            state.append(&changes)?;
            state.apply(&changes);
        }
        Ok(true)
    })
}

/// 在同一批里提交一个调用终态与它的配对 tool 消息。
///
/// 已被停止、失败或恢复批次闭合的调用保持原状态:迟到结果不重写、不
/// 重复配对。
pub(crate) fn commit(
    session: &Session,
    target: Target<'_>,
    terminal: Value,
    message: Value,
    turn_id: &str,
    qualification: Option<&dyn Qualification>,
) -> crate::errors::Result<()> {
    let call_ref = terminal["callRef"].as_str().unwrap_or_default().to_owned();
    qualification::qualified(session, qualification, |state| {
        if state
            .calls
            .get(&call_ref)
            .is_some_and(|existing| existing["status"] != "running")
        {
            return Ok(());
        }
        let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
        let mut changes = vec![change(format!("call:{call_ref}"), terminal)];
        append_messages(
            &mut changes,
            &target.record_id(),
            &conversation,
            vec![message],
            turn_id,
        );
        state.append(&changes)?;
        state.apply(&changes);
        Ok(())
    })
}

/// 已收尾输入携带的收束原因:它自己的 code,否则它的状态,再否则 cancelled。
pub(crate) fn settled_close_code(state: &SessionState, request_id: &str) -> String {
    state
        .input(request_id)
        .and_then(|record| {
            record["code"]
                .as_str()
                .or_else(|| record["status"].as_str())
        })
        .unwrap_or("cancelled")
        .to_owned()
}

/// 收尾一次迟到的模型结果:结果本身丢弃,批次已提交进历史的调用按收束
/// 原因闭合,配对不变式在迟到到达后仍然成立。
pub(crate) fn close_late_result(
    session: &Session,
    target: Target<'_>,
    turn: &str,
    request_id: &str,
) -> crate::errors::Result<()> {
    let mut state = session.lock();
    let mut changes = Vec::new();
    let mut messages = Vec::new();
    let code = settled_close_code(&state, request_id);
    stage_open_closures(
        &state,
        target,
        &mut changes,
        &mut messages,
        turn,
        request_id,
        &code,
    );
    if changes.is_empty() {
        return Ok(());
    }
    let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
    append_messages(
        &mut changes,
        &target.record_id(),
        &conversation,
        messages,
        turn,
    );
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

/// 冷恢复续等一个已接纳 observe 后，原批未开始的兄弟不会再调度。
/// 在下一模型前按声明序配对；只处理显式 false，旧串行/已派发事实不变。
pub(crate) fn close_unstarted_siblings(
    session: &Session,
    target: Target<'_>,
    turn: &str,
    request_id: &str,
    resumed_call: &str,
) -> crate::errors::Result<()> {
    let mut state = session.lock();
    if session.closing() || state.settled_for(request_id) {
        return Ok(());
    }
    let declaration = state
        .messages_of(target)
        .iter()
        .find(|message| {
            message["turnId"] == turn
                && message["role"] == "assistant"
                && message["toolCalls"]
                    .as_array()
                    .is_some_and(|calls| calls.iter().any(|call| call["callRef"] == resumed_call))
        })
        .cloned()
        .ok_or_else(corrupt)?;
    let directory = crate::core::artifacts_dir(state.journal.path());
    let mut changes = Vec::new();
    let mut messages = Vec::new();
    for call in declaration["toolCalls"].as_array().into_iter().flatten() {
        let reference = call["callRef"].as_str().unwrap_or_default();
        if !state.calls.get(reference).is_some_and(|value| {
            value["status"] == "running" && value["dispatchStarted"].as_bool() == Some(false)
        }) {
            continue;
        }
        stage_closure(
            &state,
            target,
            call,
            turn,
            request_id,
            "result-unknown",
            &directory,
            &mut changes,
            &mut messages,
        );
    }
    if changes.is_empty() {
        return Ok(());
    }
    let conversation = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
    append_messages(
        &mut changes,
        &target.record_id(),
        &conversation,
        messages,
        turn,
    );
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

/// 扫清并提交已收束 turn 下残留的未配对调用;没有残留时不写。
///
/// 回执消息各带自己的 turnId,因此按物理下标手工推进计数,一条 conversation
/// 记录变更承载终值。
pub(crate) fn close_stranded_closures(
    session: &Session,
    target: Target<'_>,
) -> crate::errors::Result<()> {
    let mut state = session.lock();
    let mut changes = Vec::new();
    let mut messages = Vec::new();
    stage_stranded_closures(&state, target, &mut changes, &mut messages);
    if changes.is_empty() {
        return Ok(());
    }
    let conversation_id = state
        .conversation_of(target)
        .and_then(|conversation| conversation["conversationId"].as_str().map(str::to_owned))
        .ok_or_else(corrupt)?;
    let mut bumped = state.conversation_of(target).cloned().ok_or_else(corrupt)?;
    for mut message in messages {
        let index = bumped["messageCount"].as_u64().unwrap_or_default() as usize;
        message["index"] = json!(index);
        changes.push(change(
            crate::core::conversation::message_id(&conversation_id, index),
            message,
        ));
        bumped["messageCount"] = json!(index as u64 + 1);
    }
    changes.push(change(target.record_id(), bumped));
    state.append(&changes)?;
    state.apply(&changes);
    Ok(())
}

/// 闭合一个 turn 尚未配对的调用,保证历史始终可配对。
///
/// 未派发的调用按 `not-executed` 闭合;已派发仍 `running` 的调用按
/// `failed` + 收束原因闭合——外部结果未确认,不猜测。"是否已派发"只读持久
/// 事实:显式 `dispatchStarted: false` 的声明占位是未派发,其余 running 记录
/// (含 `safe` 在进入 `execute` 的那一刻写下的那一笔)都是已派发。失败、停止
/// 与恢复批次都经过这里。call 记录变更进 `changes`,回执消息值进 `messages`,
/// 由调用方成组入史。
pub(crate) fn stage_open_closures(
    state: &SessionState,
    target: Target<'_>,
    changes: &mut Vec<Value>,
    messages: &mut Vec<Value>,
    turn_id: &str,
    request_id: &str,
    code: &str,
) {
    let directory = crate::core::artifacts_dir(state.journal.path());
    for message in state.messages_of(target) {
        if message["turnId"] != turn_id || message["role"] != "assistant" {
            continue;
        }
        for call in message["toolCalls"].as_array().into_iter().flatten() {
            stage_closure(
                state, target, call, turn_id, request_id, code, &directory, changes, messages,
            );
        }
    }
}

/// 闭合已收束 turn 下仍未配对的调用。
///
/// 停止批与批次提交之间的残留形态——调用在停止决定落盘之后才被提交为
/// running——在下一次复用或恢复对话前由此扫清;收束原因是所属 turn 的状态。
pub(crate) fn stage_stranded_closures(
    state: &SessionState,
    target: Target<'_>,
    changes: &mut Vec<Value>,
    messages: &mut Vec<Value>,
) {
    let directory = crate::core::artifacts_dir(state.journal.path());
    for message in state.messages_of(target) {
        if message["role"] != "assistant" {
            continue;
        }
        let calls = message["toolCalls"].as_array().into_iter().flatten();
        for call in calls.cloned().collect::<Vec<_>>() {
            let turn = message["turnId"].as_str().unwrap_or_default().to_owned();
            let Some(record) = state.turns.get(&turn) else {
                continue;
            };
            let status = record["status"].as_str().unwrap_or_default();
            // 仍开放的 turn(running/blocked)不扫清:它的批次还在推进。
            if crate::session::OPEN_TURNS.contains(&status) {
                continue;
            }
            let request_id = record["requestId"].as_str().unwrap_or_default().to_owned();
            stage_closure(
                state,
                target,
                &call,
                &turn,
                &request_id,
                status,
                &directory,
                changes,
                messages,
            );
        }
    }
}

/// 一个未配对调用的闭合变更与回执;已配对或已终结的调用原样跳过。
fn stage_closure(
    state: &SessionState,
    target: Target<'_>,
    call: &Value,
    turn_id: &str,
    request_id: &str,
    code: &str,
    directory: &Path,
    changes: &mut Vec<Value>,
    messages: &mut Vec<Value>,
) {
    let reference = call["callRef"].as_str().unwrap_or_default();
    if receipted(state, target, reference) {
        return;
    }
    let value = match state.calls.get(reference) {
        Some(existing) if existing["status"] == "running" => {
            let never_dispatched = existing["dispatchStarted"].as_bool() == Some(false);
            let saved_turn = existing["turnId"].as_str().unwrap_or_default();
            let saved_request = existing["requestId"].as_str().unwrap_or_default();
            if code == "result-unknown" && !never_dispatched {
                let directory = super::discovery::turn_declares_system_search(
                    state.journal.records(),
                    saved_turn,
                    saved_request,
                )
                .then(|| super::discovery::saved_directory_receipt(existing))
                .flatten();
                let restored = directory.or_else(|| {
                    super::skill_tools::turn_declares_system_skill(
                        state.journal.records(),
                        saved_turn,
                        saved_request,
                        existing["name"].as_str().unwrap_or_default(),
                    )
                    .then(|| super::skill_tools::saved_skill_receipt(existing))
                    .flatten()
                });
                if let Some((closed, content)) = restored {
                    changes.push(change(format!("call:{reference}"), closed));
                    let receipt_message = tool_value(call, &content, false);
                    messages.push(change_turn(receipt_message, turn_id));
                    return;
                }
            }
            let mut closed = existing.clone();
            closed["status"] = json!(if never_dispatched {
                "not-executed"
            } else {
                "failed"
            });
            closed["error"] = failure(code, None);
            closed
        }
        Some(_) => return,
        None => {
            let record = json!({"requestId": request_id});
            match rejected(call, &record, turn_id, code, None, directory) {
                Ok(value) => value,
                Err(_) => return,
            }
        }
    };
    changes.push(change(format!("call:{reference}"), value));
    let receipt_message = tool_value(call, &error_text(code, None), true);
    // 回执消息自带 turnId:成组追加会覆盖同一值,扫清路径因此也能带自己的 turn。
    messages.push(change_turn(receipt_message, turn_id));
}

/// 给一条回执消息盖上它自己的 turnId。
fn change_turn(mut message: Value, turn_id: &str) -> Value {
    message["turnId"] = json!(turn_id);
    message
}

/// 一个调用是否已有配对回执消息在历史里。
fn receipted(state: &SessionState, target: Target<'_>, call_ref: &str) -> bool {
    state
        .messages_of(target)
        .iter()
        .any(|message| message["role"] == "tool" && message["callRef"] == call_ref)
}

fn corrupt() -> crate::errors::Error {
    crate::errors::Error::new("corrupt-session", 503)
}

/// 测试会合:`open_running` 在取得会话锁之前调用它。按 session 分开,
/// 其它会话的派发不受影响。生产路径不安装。
static OPEN_RUNNING_GATE: LazyLock<Mutex<HashMap<String, Arc<dyn Fn() + Send + Sync>>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

fn enter_open_running_gate(session: &Session) {
    let enter = {
        let guard = OPEN_RUNNING_GATE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        guard.get(session.session_id()).cloned()
    };
    if let Some(enter) = enter {
        enter();
    }
}

impl Session {
    /// 在 `open_running` 取得会话锁之前安装一次会合。`None` 卸下该 session;
    /// 空 id 卸下全部。
    ///
    /// 只给测试把停止批插进「派发前登记」与「停止闭合」争同一把锁的窗口。
    /// 阻塞等待的接纳会握着会话级接纳锁走到这里,回调不能再进入同 session
    /// 的阻塞接纳。不进入宿主契约:不授权、不写日志、不改变未安装时的派发。
    #[doc(hidden)]
    pub fn arm_open_running_gate(session_id: &str, enter: Option<Arc<dyn Fn() + Send + Sync>>) {
        let mut guard = OPEN_RUNNING_GATE
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        match enter {
            Some(enter) if !session_id.is_empty() => {
                guard.insert(session_id.to_owned(), enter);
            }
            _ if session_id.is_empty() => guard.clear(),
            _ => {
                guard.remove(session_id);
            }
        }
    }
}

#[cfg(test)]
mod continuation_tests {
    use super::checked_continuation;
    use serde_json::{Value, json};

    fn link() -> Value {
        json!({
            "p1": format!("p1.{}", "ab".repeat(32)),
            "kind": "evidence",
            "bytes": 12,
            "digest": "cd".repeat(32),
        })
    }

    fn record(continuation: Option<Value>) -> Value {
        let mut value = json!({"callRef": "c", "status": "succeeded"});
        if let Some(continuation) = continuation {
            value["continuation"] = continuation;
        }
        value
    }

    #[test]
    fn absent_continuation_keeps_the_old_record_and_garbage_is_corrupt() {
        assert!(checked_continuation(&record(None)).is_ok());
        let mut valid = link();
        valid["bytes"] = Value::Number(serde_json::Number::from_f64(1.0).unwrap());
        assert!(checked_continuation(&record(Some(valid))).is_ok());
        let cases = [
            json!({"p1": "p1.ab"}),
            json!({
                "p1": format!("p1.{}", "ab".repeat(32)),
                "kind": "evidence",
                "bytes": 1,
                "digest": "cd".repeat(32),
                "extra": true,
            }),
            {
                let mut broken = link();
                broken["p1"] = json!(format!("p1.{}", "AB".repeat(32)));
                broken
            },
            {
                let mut broken = link();
                broken["kind"] = json!("display");
                broken
            },
            {
                let mut broken = link();
                broken["bytes"] = json!(-1);
                broken
            },
            {
                let mut broken = link();
                broken["bytes"] = Value::Number(serde_json::Number::from_f64(1.5).unwrap());
                broken
            },
            {
                let mut broken = link();
                broken["bytes"] = json!((1_u64 << 53));
                broken
            },
            {
                let mut broken = link();
                broken["digest"] = json!("cd".repeat(31));
                broken
            },
            {
                let mut broken = link();
                broken["digest"] = json!("CD".repeat(32));
                broken
            },
            json!("p1"),
            Value::Null,
        ];
        for continuation in cases {
            let error = checked_continuation(&record(Some(continuation))).unwrap_err();
            assert_eq!(error.code, "corrupt-session");
            assert_eq!(error.status, 503);
        }
    }

    #[test]
    fn producer_call_ref_is_optional_and_strictly_validated_on_replay() {
        let base = |name: &str, status: &str, producer: Option<Value>| {
            let mut value = json!({
                "callRef": "read-call",
                "name": name,
                "status": status,
            });
            if let Some(producer) = producer {
                value["producerCallRef"] = producer;
            }
            value
        };
        assert!(checked_continuation(&base("read_artifact", "succeeded", None)).is_ok());
        assert!(checked_continuation(&base("echo", "succeeded", None)).is_ok());
        assert!(
            checked_continuation(&base("read_artifact", "succeeded", Some(json!("prod-1"))))
                .is_ok()
        );
        let invalid_cases = [
            base("read_artifact", "succeeded", Some(json!(""))),
            base("read_artifact", "succeeded", Some(json!(" "))),
            base("read_artifact", "succeeded", Some(json!("prod 1"))),
            base("read_artifact", "succeeded", Some(json!("prod\n1"))),
            base("read_artifact", "succeeded", Some(json!("read-call"))),
            base("read_artifact", "succeeded", Some(Value::Null)),
            base("read_artifact", "succeeded", Some(json!(123))),
            base("read_artifact", "succeeded", Some(json!(true))),
            base("read_artifact", "failed", Some(json!("prod-1"))),
            base("read_artifact", "running", Some(json!("prod-1"))),
            base("read_artifact", "not-executed", Some(json!("prod-1"))),
            base("echo", "succeeded", Some(json!("prod-1"))),
        ];
        for invalid in invalid_cases {
            let error = checked_continuation(&invalid).unwrap_err();
            assert_eq!(error.code, "corrupt-session");
            assert_eq!(error.status, 503);
        }
    }

    #[test]
    fn recall_request_ref_is_optional_and_strictly_validated_on_replay() {
        let base = |name: &str, status: &str, recall_ref: Option<Value>| {
            let mut value = json!({
                "callRef": "recall-call",
                "name": name,
                "status": status,
            });
            if let Some(recall_ref) = recall_ref {
                value["recallRequestRef"] = recall_ref;
            }
            value
        };
        assert!(checked_continuation(&base("recall", "succeeded", None)).is_ok());
        assert!(checked_continuation(&base("recall", "succeeded", Some(json!("req-1")))).is_ok());
        for invalid in [
            base("recall", "succeeded", Some(json!(""))),
            base("recall", "succeeded", Some(json!("req 1"))),
            base("recall", "succeeded", Some(Value::Null)),
            base("recall", "failed", Some(json!("req-1"))),
            base("recall", "running", Some(json!("req-1"))),
            base("echo", "succeeded", Some(json!("req-1"))),
        ] {
            let error = checked_continuation(&invalid).unwrap_err();
            assert_eq!(error.code, "corrupt-session");
            assert_eq!(error.status, 503);
        }
    }

    #[test]
    fn discovery_commit_is_optional_and_strictly_validated_on_replay() {
        let fp = "a".repeat(64);
        let valid = json!({
            "requestRef": "req-1",
            "candidates": [{"name": "alpha", "fingerprint": fp}],
        });
        let base = |name: &str, status: &str, discovery: Option<Value>| {
            let mut value = json!({
                "callRef": "search-call",
                "name": name,
                "status": status,
            });
            if let Some(discovery) = discovery {
                value["discovery"] = discovery;
            }
            value
        };
        assert!(checked_continuation(&base("search_tools", "succeeded", None)).is_ok());
        assert!(
            checked_continuation(&base("search_tools", "succeeded", Some(valid.clone()))).is_ok()
        );
        assert!(
            checked_continuation(&base(
                "search_tools",
                "succeeded",
                Some(json!({"requestRef": "req-1", "candidates": []})),
            ))
            .is_ok()
        );
        for invalid in [
            base("search_tools", "failed", Some(valid.clone())),
            base("search_tools", "running", Some(valid.clone())),
            base("echo", "succeeded", Some(valid)),
            base(
                "search_tools",
                "succeeded",
                Some(json!({"requestRef": "", "candidates": []})),
            ),
            base(
                "search_tools",
                "succeeded",
                Some(json!({"requestRef": "req 1", "candidates": []})),
            ),
            base(
                "search_tools",
                "succeeded",
                Some(json!({"requestRef": "req-1", "candidates": [], "extra": 1})),
            ),
            base(
                "search_tools",
                "succeeded",
                Some(
                    json!({"requestRef": "req-1", "candidates": [{"name": "alpha", "fingerprint": "bad"}]}),
                ),
            ),
            base(
                "search_tools",
                "succeeded",
                Some(
                    json!({"requestRef": "req-1", "candidates": [{"name": "alpha beta", "fingerprint": "a".repeat(64)}]}),
                ),
            ),
        ] {
            let error = checked_continuation(&invalid).unwrap_err();
            assert_eq!(error.code, "corrupt-session");
            assert_eq!(error.status, 503);
        }
    }
}

#[cfg(test)]
mod response_tests {
    use super::assistant_value;
    use serde_json::json;

    #[test]
    fn adopted_response_is_cloned_in_order_and_only_uses_the_explicit_reference() {
        let calls =
            vec![json!({"callRef":"runtime","id":"provider","name":"fetch","arguments":"{}"})];
        let result = json!({"text":"答🙂", "responseRef":"forged", "blocks":[
            {"type":"reasoning","text":"先"}, {"type":"text","text":""},
            {"type":"reasoning","text":""}, {"type":"text","text":"答🙂"},
            {"type":"reasoning","text":"后"}, {"type":"reasoning","text":"邻"}]});
        let before = result.clone();
        let original_calls = calls.clone();
        let mut message = assistant_value(&calls, Some((&result, "actual-final-request")));
        assert_eq!(message["content"], result["text"]);
        assert_eq!(message["blocks"], result["blocks"]);
        assert_eq!(message["responseRef"], "actual-final-request");
        assert_eq!(message["toolCalls"], json!(calls));
        message["blocks"][0]["text"] = json!("changed");
        message["toolCalls"][0]["arguments"] = json!("changed");
        assert_eq!(result, before);
        assert_eq!(calls, original_calls);
    }

    #[test]
    fn absent_adoption_keeps_the_legacy_declaration_without_body_or_identity() {
        let forged = json!({"callRef":"runtime", "id":"provider", "name":"fetch", "arguments":"{}",
            "responseRef":"forged", "text":"unused", "blocks":[{"type":"text","text":"unused"}]});
        let message = assistant_value(&[forged], None);
        assert_eq!(message["content"], "");
        assert!(message.get("blocks").is_none());
        assert!(message.get("responseRef").is_none());
        assert_eq!(
            message["toolCalls"],
            json!([{"callRef":"runtime","id":"provider","name":"fetch","arguments":"{}"}])
        );
    }
}
