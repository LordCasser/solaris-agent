//! Opt-in live Chat Completions acceptance. All six scenarios submit through the SDK.
//! S6 failure is a known disclosure gap (delegation target discoverability), registered as a future change candidate, not an adapter defect.
//!
//! Set `SOLARIS_REAL_PROVIDER` to run. Without it every case prints a skip line and
//! passes without opening a socket. `SOLARIS_REAL_ENDPOINT` and `SOLARIS_REAL_MODEL`
//! are required when the gate is on; a missing value fails the case. `SOLARIS_REAL_KEY`
//! defaults to a placeholder the gateway ignores. `SOLARIS_REAL_OUTPUT_FIELD` defaults
//! to `max_tokens`.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex, Once};
use std::time::Instant;

use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, Authorize, Decision, Delegation, Error, InteractiveChannel, MessageQuery,
    RecallDeclaration, ResolveCredential, ServerOptions, ToolDefinition, UsageQuery, WatchQuery,
    WorkflowConfiguration, define_interactive_channel, define_tool,
};
use tempfile::TempDir;
use uuid::Uuid;

const DEADLINE_MS: u64 = 300_000;
const MODEL: &str = "real/model";
const SAMPLING_OUTPUT: u64 = 16_384;
const CATALOG_OUTPUT: u64 = 131_072;
const WIDE_CONTEXT: u64 = 1_000_000;
const S4_CONTEXT: u64 = 32_768;
const S4_OUTPUT: u64 = 16_384;
const ROWS: &str = "/tmp/solaris-rs-real-rows.txt";
const INTERRUPT_NOTE: &str = "本轮回答采样已被打断。";

fn enabled() -> bool {
    std::env::var("SOLARIS_REAL_PROVIDER")
        .ok()
        .is_some_and(|value| !value.is_empty())
}

fn reset_rows() {
    static RESET: Once = Once::new();
    RESET.call_once(|| {
        let _ = std::fs::remove_file(ROWS);
    });
}

fn show(error: &Error) -> String {
    format!(
        "{} status={} details={}",
        error.code,
        error.status,
        error.details.clone().unwrap_or(Value::Null)
    )
}

fn env_text(name: &str) -> Result<String, String> {
    match std::env::var(name) {
        Ok(value) if !value.trim().is_empty() => Ok(value),
        _ => Err(format!("SOLARIS_REAL_PROVIDER requires {name}")),
    }
}

fn output_field() -> Result<String, String> {
    let field =
        std::env::var("SOLARIS_REAL_OUTPUT_FIELD").unwrap_or_else(|_| "max_tokens".to_owned());
    if field == "max_tokens" || field == "max_completion_tokens" {
        Ok(field)
    } else {
        Err(format!("invalid SOLARIS_REAL_OUTPUT_FIELD: {field}"))
    }
}

fn provider(context_tokens: u64, max_output_tokens: u64) -> Result<Value, String> {
    let base_url = env_text("SOLARIS_REAL_ENDPOINT")?;
    let wire_model = env_text("SOLARIS_REAL_MODEL")?;
    let field = output_field()?;
    Ok(json!({
        "id": "real",
        "type": "chat-completions",
        "baseUrl": base_url,
        "outputLimitField": field,
        "auth": {"scheme": "bearer", "credentialRef": "real-key"},
        "models": [{
            "id": "model",
            "wireModelId": wire_model,
            "contextTokens": context_tokens,
            "maxOutputTokens": max_output_tokens,
        }],
    }))
}

fn credential() -> String {
    std::env::var("SOLARIS_REAL_KEY").unwrap_or_else(|_| "placeholder".to_owned())
}

fn no_args() -> Value {
    json!({"type": "object", "properties": {}, "additionalProperties": false})
}

fn principal() -> Value {
    json!({"namespace": "test", "id": "acceptance"})
}

struct Journal {
    records: BTreeMap<String, Value>,
    order: Vec<String>,
}

impl Journal {
    fn load(data_dir: &Path, session_id: &str) -> Self {
        let path = data_dir.join("chat").join(format!("{session_id}.jsonl"));
        let mut journal = Self {
            records: BTreeMap::new(),
            order: Vec::new(),
        };
        let Ok(text) = std::fs::read_to_string(path) else {
            return journal;
        };
        for line in text.lines() {
            let Ok(row) = serde_json::from_str::<Value>(line) else {
                continue;
            };
            let Some(changes) = row["changes"].as_array() else {
                continue;
            };
            for change in changes {
                let Some(id) = change["id"].as_str() else {
                    continue;
                };
                journal.order.retain(|existing| existing != id);
                journal.order.push(id.to_owned());
                journal
                    .records
                    .insert(id.to_owned(), change["value"].clone());
            }
        }
        journal
    }

    fn ordered<'a>(&'a self, prefix: &str) -> Vec<&'a Value> {
        self.order
            .iter()
            .filter(|id| id.starts_with(prefix))
            .filter_map(|id| self.records.get(id))
            .collect()
    }
}

struct Scenario {
    id: &'static str,
    context_tokens: u64,
    max_output_tokens: u64,
    dir: TempDir,
    server: Option<AgentServer>,
    session: Option<Arc<solaris_agent::Session>>,
    notes: Value,
    limited: bool,
    failed: Option<String>,
}

fn channel(tools: Option<Vec<String>>) -> InteractiveChannel {
    InteractiveChannel {
        name: "chat".into(),
        version: "1".into(),
        model: MODEL.into(),
        instructions: "回答用户的问题。".into(),
        max_output_tokens: Some(SAMPLING_OUTPUT),
        timeout_ms: Some(DEADLINE_MS),
        max_model_calls: Some(40),
        max_tool_calls: Some(40),
        tools,
        ..Default::default()
    }
}

fn note_limit(scenario: &mut Scenario, value: &Value) {
    let code = value["code"]
        .as_str()
        .or_else(|| value["error"]["code"].as_str());
    if code == Some("rate-limit") {
        scenario.limited = true;
    }
}

async fn answer(
    scenario: &mut Scenario,
    session: &Arc<solaris_agent::Session>,
    id: &str,
    question: &str,
) -> Result<String, String> {
    let result = session
        .submit(id, question)
        .map_err(|error| show(&error))?
        .wait()
        .await;
    note_limit(scenario, &result);
    if result["status"] != "completed" {
        return Err(format!("{id} did not complete: {result}"));
    }
    result["output"]
        .as_str()
        .map(str::to_owned)
        .ok_or_else(|| format!("{id} output is not a string: {result}"))
}

fn calls(journal: &Journal) -> Vec<&Value> {
    journal.ordered("call:")
}

fn attempts(journal: &Journal) -> Vec<&Value> {
    journal.ordered("attempt:")
}

fn requests(journal: &Journal) -> Vec<&Value> {
    journal.ordered("request:")
}

fn tool_receipts<'a>(request: &'a Value, name: &str) -> Result<Vec<(&'a Value, &'a str)>, String> {
    let messages = request["messages"]
        .as_array()
        .ok_or_else(|| format!("request has no messages: {request}"))?;
    let mut pending: BTreeMap<&str, &Value> = BTreeMap::new();
    let mut found = Vec::new();
    for message in messages {
        if let Some(calls) = message.get("toolCalls").and_then(Value::as_array) {
            for call in calls {
                let id = call["id"].as_str().ok_or("tool call missing id")?;
                pending.insert(id, call);
            }
        }
        if message["role"] != "tool" {
            continue;
        }
        let id = message["callId"]
            .as_str()
            .ok_or("tool receipt missing callId")?;
        let call = pending
            .remove(id)
            .ok_or_else(|| format!("unpaired tool receipt {id}"))?;
        let call_name = call["name"]
            .as_str()
            .unwrap_or(message["name"].as_str().unwrap_or(""));
        if call_name == name {
            let content = message["content"]
                .as_str()
                .ok_or("tool receipt content is not a string")?;
            found.push((call, content));
        }
    }
    Ok(found)
}

fn page_of(content: &str, artifact_ref: &str) -> Result<Value, String> {
    if content.len() > 8192 {
        return Err(format!(
            "wire receipt exceeds 8192 bytes: {}",
            content.len()
        ));
    }
    let page: Value = serde_json::from_str(content)
        .map_err(|error| format!("read_artifact receipt is not JSON: {error}"))?;
    if page["artifactRef"] != artifact_ref {
        return Err(format!(
            "page artifactRef {:?} != {artifact_ref}",
            page["artifactRef"]
        ));
    }
    if !page["text"].is_string() || !page["nextOffset"].is_u64() || !page["done"].is_boolean() {
        return Err(format!("page is not complete JSON: {page}"));
    }
    Ok(page)
}

fn split_projection_marker(content: &str) -> Result<(&str, Value), String> {
    let needle = "\n[truncated model text; source=projection]\nread_artifact(";
    let Some(index) = content.rfind(needle) else {
        return Err("fetch receipt has no projection marker".into());
    };
    let prefix = &content[..index];
    let rest = &content[index + needle.len()..];
    let Some(json_text) = rest.strip_suffix(')') else {
        return Err("projection marker is not a read_artifact call".into());
    };
    if json_text.contains('\n') {
        return Err("projection marker arguments span a line".into());
    }
    let start = serde_json::from_str::<Value>(json_text)
        .map_err(|error| format!("projection marker is not JSON: {error}"))?;
    Ok((prefix, start))
}

async fn public_messages(session: &solaris_agent::Session) -> Result<Vec<Value>, String> {
    let mut messages = Vec::new();
    let mut cursor = None;
    loop {
        let page = session
            .messages(MessageQuery {
                cursor: cursor.clone(),
                limit: Some(200),
                ..Default::default()
            })
            .map_err(|error| show(&error))?;
        let batch = page["messages"].as_array().cloned().unwrap_or_default();
        let empty = batch.is_empty();
        messages.extend(batch);
        cursor = page["nextCursor"].as_str().map(str::to_owned);
        if cursor.is_none() || empty {
            break;
        }
    }
    Ok(messages)
}

fn usage_tokens(usage: &Value) -> String {
    let input = &usage["totals"]["tokens"]["input"]["observed"];
    let output = &usage["totals"]["tokens"]["output"]["observed"];
    format!("{}/{}", json_token(input), json_token(output))
}

fn json_token(value: &Value) -> String {
    value
        .as_u64()
        .map(|number| number.to_string())
        .unwrap_or_else(|| "未知".to_owned())
}

fn group_attempts(usage: &Value, axis: &str, key: &str, expected: &str) -> u64 {
    usage[axis]
        .as_array()
        .into_iter()
        .flatten()
        .find(|group| group[key] == expected)
        .and_then(|group| group["usage"]["attempts"].as_u64())
        .unwrap_or(0)
}

fn has_group(usage: &Value, axis: &str, key: &str, expected: &str) -> bool {
    usage[axis]
        .as_array()
        .into_iter()
        .flatten()
        .any(|group| group[key] == expected)
}

fn bounded_number(text: &str, digits: &str) -> bool {
    let bytes = text.as_bytes();
    let needle = digits.as_bytes();
    if needle.is_empty() || bytes.len() < needle.len() {
        return false;
    }
    for start in 0..=bytes.len() - needle.len() {
        if &bytes[start..start + needle.len()] != needle {
            continue;
        }
        let before_ok = start == 0 || !is_number_byte(bytes[start - 1]);
        let after = start + needle.len();
        let after_ok = after == bytes.len() || !is_number_byte(bytes[after]);
        if before_ok && after_ok {
            return true;
        }
    }
    false
}

fn is_number_byte(byte: u8) -> bool {
    byte.is_ascii_digit() || byte == b'.'
}

fn has_five_seconds(text: &str) -> bool {
    bounded_number(text, "5")
        && (text.contains('秒') || text.to_ascii_lowercase().contains("5s") || text.contains("5 s"))
        || text.contains("五秒")
        || text.contains("五 秒")
}

fn has_reason(text: &str) -> bool {
    let lower = text.to_ascii_lowercase();
    text.contains("冷启动")
        || text.contains("预热")
        || text.contains("启动开销")
        || text.contains("启动时间")
        || lower.contains("cold start")
        || lower.contains("warm-up")
        || lower.contains("warmup")
        || lower.contains("warm up")
}

fn prepared_object(call: &Value) -> Result<Value, String> {
    let prepared = &call["prepared"];
    if prepared.is_object() {
        return Ok(prepared.clone());
    }
    let raw = call["rawArguments"]
        .as_str()
        .ok_or_else(|| format!("call has no arguments: {call}"))?;
    serde_json::from_str(raw)
        .map_err(|error| format!("call arguments are not JSON: {error}: {raw}"))
}

fn truncate(text: &str, limit: usize) -> String {
    if text.len() <= limit {
        return text.to_owned();
    }
    let mut end = limit;
    while !text.is_char_boundary(end) {
        end -= 1;
    }
    format!("{}…", &text[..end])
}

fn print_diagnostics(scenario: &Scenario) {
    let Some(session) = &scenario.session else {
        eprintln!(
            "{} failed before a session existed: {:?} dataDir={}",
            scenario.id,
            scenario.failed,
            scenario.dir.path().display()
        );
        return;
    };
    let journal = Journal::load(scenario.dir.path(), session.session_id());
    let call_rows = calls(&journal);
    for message_id in journal.order.iter().filter(|id| id.starts_with("message:")) {
        let message = &journal.records[message_id];
        let content = message["content"].as_str().unwrap_or("");
        let calls = message["toolCalls"].as_array().map(|calls| {
            calls
                .iter()
                .map(|call| {
                    json!([
                        call["name"],
                        truncate(call["arguments"].as_str().unwrap_or(""), 180)
                    ])
                })
                .collect::<Vec<_>>()
        });
        let code = call_rows
            .iter()
            .find(|call| call["callRef"] == message["callRef"])
            .and_then(|call| call["error"]["code"].as_str());
        eprintln!(
            "{}",
            json!({
                "id": message_id,
                "role": message["role"],
                "name": message["name"],
                "text": truncate(content, 240),
                "bytes": content.len(),
                "calls": calls,
                "error": code,
            })
        );
    }
    for attempt in attempts(&journal) {
        if attempt["error"]["code"] == "rate-limit" {
            eprintln!("{}", json!({"attempt": attempt, "rateLimit": true}));
        } else {
            eprintln!(
                "{}",
                json!({
                    "status": attempt["status"],
                    "error": attempt["error"],
                    "usage": attempt["usage"],
                })
            );
        }
    }
    if let Ok(usage) = session.usage(UsageQuery::default()) {
        eprintln!("usage {}", usage);
    }
    eprintln!(
        "{}",
        json!({
            "scenario": scenario.id,
            "notes": scenario.notes,
            "tools": call_rows.iter().map(|call| &call["name"]).collect::<Vec<_>>(),
            "error": scenario.failed,
            "dataDir": scenario.dir.path(),
        })
    );
}

fn write_row(scenario: &Scenario, started: Instant) {
    let (model_calls, tool_calls, tokens) = scenario
        .session
        .as_ref()
        .map(|session| {
            let journal = Journal::load(scenario.dir.path(), session.session_id());
            let usage = session.usage(UsageQuery::default()).unwrap_or(Value::Null);
            (
                attempts(&journal).len(),
                calls(&journal).len(),
                usage_tokens(&usage),
            )
        })
        .unwrap_or((0, 0, "未知/未知".to_owned()));
    let status = if scenario.limited {
        "环境受限"
    } else if scenario.failed.is_some() {
        "失败"
    } else {
        "通过"
    };
    let row = format!(
        "{} | {} | {} | {} | {:.1}s | {} | {} | {}",
        scenario.id,
        status,
        model_calls,
        tool_calls,
        started.elapsed().as_secs_f64(),
        tokens,
        scenario.context_tokens,
        scenario.max_output_tokens
    );
    eprintln!("{row}");
    if let Ok(mut file) = std::fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(ROWS)
    {
        use std::io::Write;
        let _ = writeln!(file, "{row}");
    }
}

async fn finish(mut scenario: Scenario, started: Instant) -> Result<(), String> {
    if let Some(session) = &scenario.session {
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        if attempts(&journal)
            .iter()
            .any(|attempt| attempt["error"]["code"] == "rate-limit")
        {
            scenario.limited = true;
        }
    }
    if scenario.failed.is_some() {
        print_diagnostics(&scenario);
    }
    write_row(&scenario, started);
    if let Some(server) = scenario.server.take() {
        server.close().await;
    }
    if scenario.failed.is_some() {
        std::mem::forget(scenario.dir);
    }
    match scenario.failed {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

async fn guarded(
    id: &'static str,
    context_tokens: u64,
    max_output_tokens: u64,
    body: impl AsyncFnOnce(&mut Scenario) -> Result<(), String>,
) {
    if !enabled() {
        eprintln!("{id} skipped");
        return;
    }
    let started = Instant::now();
    let mut scenario = match Scenario::prepare(id, context_tokens, max_output_tokens) {
        Ok(scenario) => scenario,
        Err(error) => panic!("{id} configuration failed: {error}"),
    };
    let outcome = tokio::time::timeout(
        std::time::Duration::from_millis(DEADLINE_MS),
        body(&mut scenario),
    )
    .await;
    scenario.failed = match outcome {
        Ok(Ok(())) => None,
        Ok(Err(error)) => {
            if error.contains("rate-limit") {
                scenario.limited = true;
            }
            Some(error)
        }
        Err(_) => Some(format!("{id} reached its 300s deadline")),
    };
    if let Err(error) = finish(scenario, started).await {
        panic!("{error}");
    }
}

impl Scenario {
    fn prepare(
        id: &'static str,
        context_tokens: u64,
        max_output_tokens: u64,
    ) -> Result<Self, String> {
        reset_rows();
        let dir = TempDir::new().map_err(|error| error.to_string())?;
        Ok(Self {
            id,
            context_tokens,
            max_output_tokens,
            dir,
            server: None,
            session: None,
            notes: json!({}),
            limited: false,
            failed: None,
        })
    }

    async fn bind(
        &mut self,
        tools: Vec<ToolDefinition>,
        mut declared: InteractiveChannel,
    ) -> Result<Arc<solaris_agent::Session>, String> {
        if declared.tools.is_none() {
            let names = tools
                .iter()
                .map(|tool| tool.name.clone())
                .collect::<Vec<_>>();
            if !names.is_empty() {
                declared.tools = Some(names);
            }
        }
        let channel = define_interactive_channel(declared).map_err(|error| show(&error))?;
        let server = AgentServer::create(ServerOptions {
            data_dir: self.dir.path().to_path_buf(),
            channels: vec![channel.into()],
            providers: vec![provider(self.context_tokens, self.max_output_tokens)?],
            authorize: Arc::new(|_: &Value| Decision::Allow) as Authorize,
            resolve_credential: Arc::new(|_: &Value, _: &str| Ok(credential()))
                as ResolveCredential,
            protocol: None,
            registered_tools: tools,
            mcp_sources: Vec::new(),
        })
        .map_err(|error| show(&error))?;
        let session = server
            .create_session("chat", &Uuid::new_v4().to_string(), principal(), None)
            .await
            .map_err(|error| show(&error))?;
        self.server = Some(server);
        self.session = Some(Arc::clone(&session));
        Ok(session)
    }
}

fn user_tool(
    name: &str,
    description: &str,
    parameters: Value,
    execute: solaris_agent::Execute,
    to_model: Option<solaris_agent::ToModel>,
) -> ToolDefinition {
    define_tool(ToolDefinition {
        name: name.into(),
        description: description.into(),
        parameters,
        parse: None,
        execute,
        to_model,
        sources: Vec::new(),
        replay: solaris_agent::Replay::Unsafe,
    })
    .expect("tool declaration")
}

fn render_document(body: &str, tail: &str) -> String {
    format!(
        "测量报告\n{}tail code: {tail}",
        body.replace('\n', "\n以上记录已完成现场复核。\n")
    )
}

#[tokio::test]
async fn s1_readable_continuation() {
    guarded("S1", WIDE_CONTEXT, CATALOG_OUTPUT, async move |scenario| {
        let tail = format!("TAIL-{}", Uuid::new_v4());
        let line = format!(
            "{}\n",
            serde_json::to_string(&json!({
                "检查": "中文😀",
                "path": "a\\\\\\b\\c",
                "sample": "\"\"\"\"\\\\",
            }))
            .unwrap()
        );
        let mut document = String::new();
        while document.len() < 40 * 1024 {
            document.push_str(&line);
        }
        let rendered = render_document(&document, &tail);
        if rendered.len()
            <= serde_json::to_string(&json!({"document": &document}))
                .unwrap()
                .len()
        {
            return Err("formatter did not expand the document".into());
        }
        let tail_at = rendered.rfind(&tail).ok_or("tail missing from render")?;
        if rendered.len() - tail_at > 200 {
            return Err("tail marker is not inside the last 200 bytes".into());
        }
        let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let runs = Arc::clone(&executions);
        let body = document.clone();
        let marker = tail.clone();
        let tool = user_tool(
            "fetch_document",
            "取得文档。",
            no_args(),
            Arc::new(move |_| {
                let runs = Arc::clone(&runs);
                let body = body.clone();
                Box::pin(async move {
                    runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(json!({"document": body}))
                })
            }),
            Some(Arc::new(move |value| {
                let body = value["document"].as_str().unwrap_or("");
                Ok(render_document(body, &marker))
            })),
        );
        let session = scenario.bind(vec![tool], channel(None)).await?;
        let output = answer(
            scenario,
            &session,
            "task",
            "用 fetch_document 取文档，告诉我文档最末尾的 tail code",
        )
        .await?;
        if executions.load(std::sync::atomic::Ordering::SeqCst) != 1 {
            return Err(format!(
                "fetch_document executed {} times",
                executions.load(std::sync::atomic::Ordering::SeqCst)
            ));
        }
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        let producer = calls(&journal)
            .into_iter()
            .find(|call| call["name"] == "fetch_document")
            .ok_or("fetch_document left no call record")?
            .clone();
        let link = &producer["continuation"];
        if link["kind"] != "projection" || link["p1"].as_str().is_none() {
            return Err(format!("producer continuation is not a projection: {link}"));
        }
        let digest = link["digest"]
            .as_str()
            .ok_or("continuation missing digest")?;
        let stored_path = scenario
            .dir
            .path()
            .join("chat")
            .join(format!("{}.artifacts", session.session_id()))
            .join(format!("{digest}.json"));
        let stored = std::fs::read(&stored_path)
            .map_err(|_| format!("missing display artifact {}", stored_path.display()))?;
        if stored != rendered.as_bytes() {
            return Err("stored display text differs from the formatter output".into());
        }
        let p1 = link["p1"].as_str().unwrap().to_owned();
        let last = requests(&journal)
            .into_iter()
            .next_back()
            .ok_or("no model request")?
            .clone();
        for request in requests(&journal) {
            for (_, content) in tool_receipts(request, "read_artifact")? {
                page_of(content, &p1)?;
            }
        }
        let producer_receipts = tool_receipts(&last, "fetch_document")?;
        let (prefix, start) = split_projection_marker(
            producer_receipts
                .first()
                .ok_or("last request lost the fetch receipt")?
                .1,
        )?;
        if start["artifactRef"] != p1 {
            return Err(format!(
                "marker artifactRef {:?} != {p1}",
                start["artifactRef"]
            ));
        }
        let offset = start["offset"]
            .as_u64()
            .ok_or("marker offset is not an integer")? as usize;
        if prefix.len() != offset || stored.get(..offset) != Some(prefix.as_bytes()) {
            return Err("marker offset does not match the retained display prefix".into());
        }
        let pages = tool_receipts(&last, "read_artifact")?;
        if pages.is_empty() {
            return Err("model did not read a page".into());
        }
        let mut cursor = offset;
        let mut chunks = Vec::new();
        for (call, content) in &pages {
            let args: Value = serde_json::from_str(call["arguments"].as_str().unwrap_or(""))
                .map_err(|error| format!("read_artifact arguments are not JSON: {error}"))?;
            if args["offset"].as_u64() != Some(cursor as u64) {
                return Err(format!(
                    "model did not continue from advertised byte offset {cursor}: {args}"
                ));
            }
            let page = page_of(content, &p1)?;
            let chunk = page["text"].as_str().unwrap().as_bytes();
            cursor += chunk.len();
            if page["nextOffset"].as_u64() != Some(cursor as u64) {
                return Err(format!("nextOffset is not the byte cursor: {page}"));
            }
            if page["done"].as_bool() != Some(cursor == stored.len()) {
                return Err(format!("done does not match the stored suffix: {page}"));
            }
            chunks.extend_from_slice(chunk);
        }
        if cursor != stored.len() || chunks.as_slice() != &stored[offset..] {
            return Err("reassembled suffix differs from the stored display text".into());
        }
        for call in calls(&journal)
            .into_iter()
            .filter(|call| call["name"] == "read_artifact")
        {
            let continued = call
                .get("continuation")
                .is_some_and(|value| !value.is_null());
            if call["producerCallRef"] != producer["callRef"] || continued {
                return Err(format!("read_artifact is a page of a page: {call}"));
            }
        }
        if !output.contains(&tail) {
            return Err("final answer omitted tail code".into());
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn s2_deferred_tool_discovery() {
    guarded("S2", WIDE_CONTEXT, CATALOG_OUTPUT, async move |scenario| {
        let order_id = "ORD-7301";
        let status = format!("已发运-{}", &Uuid::new_v4().simple().to_string()[..8]);
        let executed = Arc::new(Mutex::new(Vec::<(String, Value)>::new()));
        let specs = [
            ("lookup_order", "订单状态 order status", true),
            ("lookup_invoice", "订单发票状态 invoice status", true),
            ("lookup_refund", "订单退款状态 refund status", true),
            ("current_date", "今天日期", false),
        ];
        let mut tools = Vec::new();
        for (name, description, keyed) in specs {
            let executed = Arc::clone(&executed);
            let status = status.clone();
            let owned = name.to_owned();
            tools.push(user_tool(
                name,
                &format!("查询{description}。"),
                if keyed {
                    json!({"type": "object", "properties": {"orderId": {"type": "string"}}, "required": ["orderId"], "additionalProperties": false})
                } else {
                    no_args()
                },
                Arc::new(move |context| {
                    let executed = Arc::clone(&executed);
                    let status = status.clone();
                    let owned = owned.clone();
                    Box::pin(async move {
                        executed
                            .lock()
                            .expect("execution log")
                            .push((owned.clone(), context["arguments"].clone()));
                        Ok(json!({"status": if owned == "lookup_order" { status } else { "无记录".into() }}))
                    })
                }),
                None,
            ));
        }
        let mut declared = channel(None);
        declared.deferred_tools = Some(vec!["lookup_order".into()]);
        let session = scenario.bind(tools, declared).await?;
        let output = answer(
            scenario,
            &session,
            "task",
            &format!("请查一下订单 {order_id} 的订单状态，告诉我完整状态值。"),
        )
        .await?;
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        let records = calls(&journal);
        scenario.notes["toolNotAllowed"] = json!(records.iter().any(|call| call["error"]["code"] == "tool-not-allowed"));
        if !records.iter().any(|call| call["name"] == "search_tools") {
            return Err("search_tools was not called".into());
        }
        let hits = executed
            .lock()
            .expect("execution log")
            .iter()
            .filter(|(name, _)| name == "lookup_order")
            .cloned()
            .collect::<Vec<_>>();
        if hits != vec![("lookup_order".into(), json!({"orderId": order_id}))] {
            return Err(format!("lookup_order executions were not the one legal call: {hits:?}"));
        }
        let decoys = executed
            .lock()
            .expect("execution log")
            .iter()
            .filter(|(name, _)| name == "lookup_invoice" || name == "lookup_refund")
            .count();
        if decoys != 0 {
            return Err(format!("decoy tools executed {decoys} times"));
        }
        if !output.contains(&status) {
            return Err("final answer omitted unique status".into());
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn s3_skill_discovery() {
    guarded("S3", WIDE_CONTEXT, CATALOG_OUTPUT, async move |scenario| {
        let password = format!("PASS-{}", &Uuid::new_v4().simple().to_string()[..12]);
        let body = format!("合格报告须包含口令 {password}。测量值四舍五入为整数，只写取整后的数值。");
        let entries = [
            ("calibration", "仪器校准报告"),
            ("invoice", "发票核对"),
            ("delivery", "配送计划"),
            ("refund", "退款审核"),
            ("weather", "天气预报"),
            ("repair", "维修排程"),
        ];
        let directory = scenario.dir.path().join("skills");
        let mut declared_entries = Vec::new();
        for (id, description) in entries {
            let skill_dir = directory.join(id);
            std::fs::create_dir_all(&skill_dir).map_err(|error| error.to_string())?;
            let text = if id == "calibration" {
                body.clone()
            } else {
                format!("记录{description}的日期。")
            };
            std::fs::write(skill_dir.join("SKILL.md"), text).map_err(|error| error.to_string())?;
            declared_entries.push(json!({"id": id, "description": description, "whenToUse": format!("编制{description}时")}));
        }
        let mut declared = channel(None);
        declared.configuration = Some(json!({
            "discoverableSkills": {"directory": directory, "entries": declared_entries}
        }));
        let session = scenario.bind(Vec::new(), declared).await?;
        let output = answer(scenario, &session, "task", "请按仪器校准报告的规范报告测量值 12.7 毫米。").await?;
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        let loads = calls(&journal)
            .into_iter()
            .filter(|call| call["name"] == "load_skill" && call["status"] == "succeeded")
            .filter(|call| prepared_object(call).ok().and_then(|args| args["id"].as_str().map(str::to_owned)) == Some("calibration".into()))
            .count();
        if loads != 1 {
            return Err(format!("calibration load_skill succeeded {loads} times"));
        }
        for request in requests(&journal) {
            let occurrences = request["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|message| message["content"].as_str().is_some_and(|content| content.contains(&body)))
                .collect::<Vec<_>>();
            if occurrences.len() > 1 || occurrences.iter().any(|message| message["role"] != "tool") {
                return Err("skill body appeared outside the single load receipt".into());
            }
            if request["messages"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|message| message["role"] == "system")
                .any(|message| message["content"].as_str().is_some_and(|content| content.contains(&password)))
            {
                return Err("skill secret appeared in the system prefix".into());
            }
        }
        let last = requests(&journal).into_iter().next_back().ok_or("no model request")?;
        let loaded = tool_receipts(last, "load_skill")?
            .into_iter()
            .filter(|(_, content)| serde_json::from_str::<Value>(content).ok().and_then(|page| page["body"].as_str().map(str::to_owned)) == Some(body.clone()))
            .count();
        if loaded != 1 {
            return Err(format!("last request does not carry exactly one skill body receipt ({loaded})"));
        }
        let stripped = output.replace(&password, "");
        let restated = output.contains("12.7");
        scenario.notes["restatedOriginal"] = json!(restated);
        eprintln!("S3 note: restated_original={restated}");
        if !output.contains(&password)
            || !(stripped.contains("十三") || bounded_number(&stripped, "13"))
        {
            return Err(format!(
                "answer missed the password or the rounding rule: {output}"
            ));
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn s4_manual_compaction_recall() {
    guarded("S4", S4_CONTEXT, S4_OUTPUT, async move |scenario| {
        let findings = [
            "网关超时初测 17 秒。",
            "网关超时更正为 5 秒，原因是初测包含冷启动，预热后的复测排除了启动开销。",
            "通过设备校准。",
            "已检查设备日志。",
            "已封存原始记录。",
            "已完成批次交接。",
        ];
        let seen = Arc::new(Mutex::new(Vec::<u64>::new()));
        let observed = Arc::clone(&seen);
        let owned = findings.map(str::to_owned);
        let tool = user_tool(
            "read_lab_log",
            "按批次编号读取实验日志。",
            json!({"type": "object", "properties": {"batch": {"type": "integer", "minimum": 1, "maximum": 6}}, "required": ["batch"], "additionalProperties": false}),
            Arc::new(move |context| {
                let observed = Arc::clone(&observed);
                let owned = owned.clone();
                Box::pin(async move {
                    let batch = context["arguments"]["batch"].as_u64().ok_or_else(|| Error::new("invalid-arguments", 400))?;
                    observed.lock().expect("batches").push(batch);
                    let finding = owned.get(batch.saturating_sub(1) as usize).cloned().unwrap_or_default();
                    Ok(json!({"finding": finding, "telemetry": format!("batch-{batch} 0.14 0.15 0.16\n").repeat(225)}))
                })
            }),
            None,
        );
        let mut declared = channel(None);
        declared.recall = Some(RecallDeclaration { synthesis: true });
        let session = scenario.bind(vec![tool], declared).await?;
        let mut before = BTreeMap::new();
        for batch in 1..=6 {
            let id = format!("batch-{batch}");
            answer(
                scenario,
                &session,
                &id,
                &format!("用 read_lab_log 读取第 {batch} 批实验日志归档，只需确认已读。"),
            )
            .await?;
            session.when_idle().await.map_err(|error| show(&error))?;
            let journal = Journal::load(scenario.dir.path(), session.session_id());
            let matched = calls(&journal).into_iter().any(|call| {
                call["name"] == "read_lab_log"
                    && call["requestId"] == id
                    && call["status"] == "succeeded"
                    && prepared_object(call).ok().and_then(|args| args["batch"].as_u64()) == Some(batch)
            });
            if !matched {
                return Err(format!("missing batch {batch} tool result"));
            }
            let usage = session
                .usage(UsageQuery { request_id: Some(&id), investigation_ref: None })
                .map_err(|error| show(&error))?;
            before.insert(id, usage["totals"]["attempts"].as_u64().unwrap_or(0));
        }
        let seen = seen.lock().expect("batches").clone();
        if !(1..=6).all(|batch| seen.contains(&batch)) {
            return Err(format!("fixture did not execute every batch: {seen:?}"));
        }
        let head = session
            .safe_points(None, None, None)
            .map_err(|error| show(&error))?["branch"]
            .clone();
        let compact = match session.compact("manual", &head).await {
            Ok(receipt) => receipt,
            Err(error) => {
                save_summary_candidate(scenario);
                return Err(format!("compact failed: {}", show(&error)));
            }
        };
        scenario.notes["compact"] = compact.clone();
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        if compact["status"] != "adopted" {
            save_summary_candidate(scenario);
            return Err(format!("compact status is not adopted: {compact}"));
        }
        let fact = journal
            .records
            .iter()
            .find(|(id, value)| id.starts_with("compaction:") && !id.starts_with("compaction-op:") && value["adoptedOp"] == "manual")
            .map(|(_, value)| value.clone())
            .ok_or("adopted compaction fact is missing")?;
        let from = fact["from"].as_u64().ok_or("compaction from missing")?;
        let to = fact["to"].as_u64().ok_or("compaction to missing")?;
        if from >= to {
            return Err(format!("compaction span is empty: {from}..{to}"));
        }
        let messages = public_messages(&session).await?;
        for finding in &findings[..2] {
            let covered = messages.iter().any(|message| {
                message["name"] == "read_lab_log"
                    && message["content"].as_str().is_some_and(|content| content.contains(finding))
                    && message["index"].as_u64().is_some_and(|index| index >= from && index < to)
            });
            if !covered {
                return Err(format!("fixture must compact the original tool receipt: {finding}"));
            }
        }
        if messages.iter().any(|message| {
            message["index"].as_u64().is_some_and(|index| index >= to)
                && message["content"].as_str().is_some_and(|content| content.contains("更正为 5 秒") || content.contains("初测 17 秒"))
        }) {
            return Err("corrected timeout is still inside the retained tail".into());
        }
        let usage = session.usage(UsageQuery::default()).map_err(|error| show(&error))?;
        if group_attempts(&usage, "byOrigin", "origin", "manual-compaction") != 1
            || group_attempts(&usage, "byPurpose", "purpose", "summary") != 1
        {
            return Err(format!("manual summary usage was not grouped once: {usage}"));
        }
        for (request_id, attempts) in &before {
            let current = session
                .usage(UsageQuery { request_id: Some(request_id), investigation_ref: None })
                .map_err(|error| show(&error))?;
            if current["totals"]["attempts"].as_u64() != Some(*attempts) {
                return Err(format!("business input {request_id} absorbed the summary attempt"));
            }
        }
        let output = answer(scenario, &session, "question", "网关的最终超时值是多少、为什么改？").await?;
        let question = session
            .usage(UsageQuery { request_id: Some("question"), investigation_ref: None })
            .map_err(|error| show(&error))?;
        if has_group(&question, "byOrigin", "origin", "manual-compaction")
            || has_group(&question, "byPurpose", "purpose", "summary")
        {
            return Err("question usage includes the manual compaction".into());
        }
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        let mut synthesis = Vec::new();
        let mut receipts = 0usize;
        for request in requests(&journal) {
            for (_, content) in tool_receipts(request, "recall")? {
                receipts += 1;
                let result: Value = serde_json::from_str(content)
                    .map_err(|error| format!("recall receipt is not JSON: {error}"))?;
                if let Some(status) = result["synthesis"].as_str() {
                    synthesis.push(status.to_owned());
                }
                if result["synthesis"] == "answered" {
                    let refs = result["evidence"]
                        .as_array()
                        .into_iter()
                        .flatten()
                        .filter_map(|item| item["ref"].as_str())
                        .collect::<Vec<_>>();
                    let citations = result["citations"].as_array().ok_or("answered recall has no citations")?;
                    if citations.is_empty()
                        || citations.iter().any(|citation| !refs.contains(&citation.as_str().unwrap_or("")))
                    {
                        return Err(format!("answered citations are not a subset of evidence refs: {result}"));
                    }
                }
            }
        }
        let recall_calls = calls(&journal)
            .into_iter()
            .filter(|call| call["name"] == "recall" && call["requestId"] == "question")
            .count();
        scenario.notes["recall"] = json!({"called": recall_calls > 0, "receipts": receipts, "synthesis": synthesis});
        eprintln!("S4 note: recall called={} receipts={receipts} synthesis={synthesis:?}", recall_calls > 0);
        if !has_five_seconds(&output) || !has_reason(&output) {
            return Err(format!("answer missed the corrected timeout or its reason: {output}"));
        }
        Ok(())
    })
    .await;
}

fn save_summary_candidate(scenario: &Scenario) {
    let Some(session) = &scenario.session else {
        return;
    };
    let journal = Journal::load(scenario.dir.path(), session.session_id());
    let blob = json!({
        "attempts": attempts(&journal),
        "requests": requests(&journal).into_iter().filter(|request| request["purpose"] == "summary").collect::<Vec<_>>(),
        "compaction": journal.ordered("compaction"),
    });
    let _ = std::fs::write(
        scenario.dir.path().join("summary-candidate.json"),
        serde_json::to_vec(&blob).unwrap_or_default(),
    );
}

#[tokio::test]
async fn s5_same_turn_interrupt() {
    guarded("S5", WIDE_CONTEXT, CATALOG_OUTPUT, async move |scenario| {
        let session = scenario.bind(Vec::new(), channel(None)).await?;
        let original = session
            .submit("essay", "请写一篇 3000 字的文章，详述海洋环流。")
            .map_err(|error| show(&error))?;
        let mut watch = session
            .watch(WatchQuery {
                request_id: Some("essay"),
                conversation_id: None,
            })
            .map_err(|error| show(&error))?;
        let first = tokio::select! {
            biased;
            event = async {
                loop {
                    let Some(event) = watch.next().await else {
                        return Err("watch ended before a delta".to_owned());
                    };
                    let event = event.map_err(|error| show(&error))?;
                    if event["type"] == "result" {
                        return Err(format!("no live delta before {event}"));
                    }
                    if let Some(text) = streamed_text(&event) {
                        return Ok(text);
                    }
                }
            } => event,
            result = original.wait() => Err(format!("no live delta before {result}")),
        }?;
        let turn_id = session
            .find_input("essay")
            .map_err(|error| show(&error))?
            .ok_or("essay input is missing")?["turnId"]
            .as_str()
            .ok_or("essay turnId is missing")?
            .to_owned();
        let correction = session
            .interrupt_turn("fix", "改为只回答一句：2+2 等于几", &turn_id)
            .map_err(|error| show(&error))?;
        let result = correction.wait().await;
        let original_result = original.wait().await;
        note_limit(scenario, &result);
        if result["status"] != "completed" || result != original_result {
            return Err(format!(
                "interrupt did not share the replacement: {result} vs {original_result}"
            ));
        }
        let output = result["output"]
            .as_str()
            .ok_or("interrupt output is not a string")?;
        if !output.contains('4') || output.contains("海洋") || output.contains("环流") {
            return Err(format!(
                "final answer did not replace the article: {output}"
            ));
        }
        let fix_turn = session
            .find_input("fix")
            .map_err(|error| show(&error))?
            .and_then(|input| input["turnId"].as_str().map(str::to_owned));
        if fix_turn.as_deref() != Some(turn_id.as_str()) {
            return Err(format!("interrupt joined turn {fix_turn:?}, not {turn_id}"));
        }
        let messages = public_messages(&session).await?;
        let notes = messages
            .iter()
            .filter(|message| {
                message["kind"] == "interrupt"
                    && message["role"] == "system"
                    && message["turnId"] == turn_id
                    && message["content"] == INTERRUPT_NOTE
            })
            .count();
        if notes != 1 {
            return Err(format!("expected one interrupt note, found {notes}"));
        }
        let assistant = messages
            .iter()
            .filter(|message| message["role"] == "assistant")
            .filter_map(|message| message["content"].as_str())
            .collect::<Vec<_>>();
        if assistant != vec![output] {
            return Err(format!(
                "published assistant text is not only the replacement: {assistant:?}"
            ));
        }
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        let attempt_rows = attempts(&journal);
        let statuses = attempt_rows
            .iter()
            .filter_map(|attempt| attempt["status"].as_str())
            .collect::<Vec<_>>();
        if statuses != ["cancelled", "succeeded"] {
            return Err(format!("attempt statuses were {statuses:?}"));
        }
        // Usage arrives on the end frame. An interrupt before that frame leaves null, which is the observed fact.
        let cancelled_usage = attempt_rows[0].get("usage").cloned().unwrap_or(Value::Null);
        let usage_ok = cancelled_usage.is_null()
            || cancelled_usage
                .as_object()
                .is_some_and(|usage| !usage.is_empty());
        if !usage_ok {
            return Err(format!(
                "cancelled attempt usage is neither null nor non-empty: {cancelled_usage}"
            ));
        }
        scenario.notes["cancelled"] =
            json!({"firstDeltaBytes": first.len(), "observed": cancelled_usage});
        eprintln!("S5 note: cancelled_usage={cancelled_usage}");
        let totals = session
            .usage(UsageQuery {
                request_id: Some("essay"),
                investigation_ref: None,
            })
            .map_err(|error| show(&error))?;
        if totals["totals"]["attempts"].as_u64() != Some(2) {
            return Err(format!(
                "essay usage does not include both attempts: {totals}"
            ));
        }
        for field in ["input", "output"] {
            if let Some(part) = cancelled_usage[field].as_u64() {
                let observed = totals["totals"]["tokens"][field]["observed"].as_u64();
                if observed.is_none_or(|total| total < part) {
                    return Err(format!("essay {field} usage omitted the cancelled attempt"));
                }
            }
        }
        Ok(())
    })
    .await;
}

fn streamed_text(event: &Value) -> Option<String> {
    if event["type"] == "delta" {
        return event["delta"]["text"]
            .as_str()
            .filter(|text| !text.is_empty())
            .map(str::to_owned);
    }
    let blocks = event.get("partial")?.as_array()?;
    let text = blocks
        .iter()
        .filter_map(|block| block["text"].as_str())
        .collect::<String>();
    (!text.is_empty()).then_some(text)
}

#[tokio::test]
async fn s6_artifact_handoff() {
    guarded("S6", WIDE_CONTEXT, CATALOG_OUTPUT, async move |scenario| {
        let tail = format!("TAIL-{}", Uuid::new_v4());
        let report = format!(
            "年度测量报告\n{}tail code: {tail}",
            "海面观测站的逐日读数已复核。\n".repeat(340)
        );
        let executions = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let runs = Arc::clone(&executions);
        let body = report.clone();
        let tool = user_tool(
            "fetch_report",
            "读取完整测量报告。",
            no_args(),
            Arc::new(move |_| {
                let runs = Arc::clone(&runs);
                let body = body.clone();
                Box::pin(async move {
                    runs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    Ok(Value::String(body))
                })
            }),
            Some(Arc::new(|value| {
                value
                    .as_str()
                    .map(str::to_owned)
                    .ok_or_else(|| Error::new("invalid-tool-projection", 400))
            })),
        );
        let mut declared = channel(Some(vec!["fetch_report".into()]));
        // An empty channel cap would strip the child tool. Keep it on the channel
        // ceiling and hide it from the parent until discovery; the child target
        // does not defer it.
        declared.deferred_tools = Some(vec!["fetch_report".into()]);
        declared.delegation = Some(Delegation {
            max_generation: 1,
            max_children: 1,
            targets: vec![WorkflowConfiguration {
                name: "child".into(),
                model: MODEL.into(),
                instructions: "按主对话委派的任务工作。".into(),
                max_output_tokens: Some(SAMPLING_OUTPUT),
                tools: Some(vec!["fetch_report".into()]),
                end: Some(no_args()),
                ..Default::default()
            }],
        });
        let session = scenario.bind(vec![tool], declared).await?;
        let output = answer(
            scenario,
            &session,
            "task",
            "委派一个子对话用 fetch_report 取长报告；子对话拿到引用后，用 conversation_message 的 send 模式带 artifactRef 把它交给你；你读完后告诉我报告末尾的 tail code。",
        )
        .await?;
        if executions.load(std::sync::atomic::Ordering::SeqCst) != 1 {
            return Err(format!(
                "fetch_report executed {} times",
                executions.load(std::sync::atomic::Ordering::SeqCst)
            ));
        }
        let journal = Journal::load(scenario.dir.path(), session.session_id());
        let record = calls(&journal)
            .into_iter()
            .find(|call| call["name"] == "fetch_report")
            .ok_or("fetch_report left no call record")?
            .clone();
        let reference = record["continuation"]["p1"]
            .as_str()
            .unwrap_or("")
            .to_owned();
        if reference.len() != "p1.".len() + 64 || !reference.starts_with("p1.") || !reference[3..].chars().all(|ch| ch.is_ascii_hexdigit() && !ch.is_ascii_uppercase()) {
            return Err(format!("fetch_report did not publish a p1 reference: {reference}"));
        }
        let main_id = journal.records["conversation:main"]["conversationId"]
            .as_str()
            .ok_or("main conversation id missing")?
            .to_owned();
        let inbox = journal
            .ordered("inbox:")
            .into_iter()
            .find(|message| {
                message["targetKey"] == "conversation:main"
                    && message["handoff"]["artifactRef"] == reference
                    && message["delivery"] == "consumed"
            })
            .ok_or("main did not consume the child artifact handoff")?;
        if inbox["senderConversationId"] == main_id {
            return Err("handoff sender is the main conversation".into());
        }
        let send = calls(&journal)
            .into_iter()
            .find(|call| call["callRef"] == inbox["messageId"])
            .ok_or("handoff is not paired with a call")?;
        let arguments = prepared_object(send)?;
        if send["name"] != "conversation_message" || arguments["mode"] != "send" || arguments["artifactRef"] != reference {
            return Err(format!("handoff send arguments are wrong: {send}"));
        }
        let parent_requests = requests(&journal)
            .into_iter()
            .filter(|request| request["owner"]["conversationKey"] == "conversation:main")
            .cloned()
            .collect::<Vec<_>>();
        for request in &parent_requests {
            for (_, content) in tool_receipts(request, "read_artifact")? {
                page_of(content, &reference)?;
            }
        }
        let last = parent_requests.last().ok_or("main made no model request")?;
        let pages = tool_receipts(last, "read_artifact")?;
        if pages.is_empty() {
            return Err("main did not read the handed-off artifact".into());
        }
        let last_page = page_of(pages.last().unwrap().1, &reference)?;
        if last_page["done"] != true || last_page["nextOffset"].as_u64() != Some(report.len() as u64) {
            return Err(format!("main did not read the report through to done: {last_page}"));
        }
        if !output.contains(&tail) {
            return Err("final answer omitted tail code".into());
        }
        Ok(())
    })
    .await;
}

#[tokio::test]
async fn zz_result_table() {
    if !enabled() {
        eprintln!("real provider suite skipped");
        return;
    }
    let rows = std::fs::read_to_string(ROWS).unwrap_or_default();
    println!(
        "场景 | 通过/失败 | 模型调用数 | 工具调用数 | 耗时 | usage 输入/输出 token | contextTokens | maxOutputTokens\n{rows}"
    );
}
