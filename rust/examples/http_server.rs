//! **参考交付层,不是 SDK 合同的一部分。**
//!
//! Solaris Agent 的 Rust 包只交付进程内函数 API:装配、session、提交、观察、取消
//! 与恢复。对外 HTTP 路由、SSE 编码、鉴权暴露和端口监听都由使用方自己装配;本文件
//! 用 `std::net` 把那套原生 API 包成一个最小的 HTTP/SSE 服务,供复制到自己的服务
//! 里改造,而不是可以直接部署的产品服务。
//!
//! - 不是 `solaris_agent` 的公开导出面,不参与 SDK 的契约、兼容性承诺或版本演进;
//! - 只依赖 `solaris_agent` 包入口与标准库(以及包本身已有的 `tokio`/`serde_json`),
//!   `use` 里没有 `crate::` 内部路径,没有第二份业务实现;
//! - 一种 channel(`text`,generation)、一个 bearer token、一个进程内 principal,
//!   刻意保持最小,便于替换成真实的鉴权、channel 目录与业务输出。
//!
//! 路由(`:channel` 为 `text`,`:id` 为 sessionId):
//!
//! ```text
//! GET    /channels/:channel/sessions                            列举
//! PUT    /channels/:channel/sessions/:id                        创建(201)/ 已存在(200)
//! GET    /channels/:channel/sessions/:id                        session 视图
//! DELETE /channels/:channel/sessions/:id                        删除(204)
//! POST   /channels/:channel/sessions/:id/inputs                 提交(202)/ 同 id 重投(200)
//! GET    /channels/:channel/sessions/:id/inputs/:requestId      输入视图
//! GET    /channels/:channel/sessions/:id/inputs/:requestId/events  SSE 观察
//! GET    /channels/:channel/sessions/:id/usage[?requestId=]     用量统计
//! POST   /channels/:channel/sessions/:id/cancellations          取消
//! POST   /channels/:channel/sessions/:id/compactions            手动压缩(201/200),generation: 400
//! GET    /channels/:channel/sessions/:id/safe-points            generation: 400
//! POST   /channels/:channel/sessions/:id/rewinds                generation: 400
//! ```
//!
//! 环境变量:`SOLARIS_API_TOKEN`、`SOLARIS_LLM_KEY`、`SOLARIS_ENDPOINT`、
//! `SOLARIS_MODEL`、`SOLARIS_CONTEXT_TOKENS`、`SOLARIS_MAX_OUTPUT_TOKENS`、
//! `SOLARIS_DATA_DIR`、`HOST`、`PORT`。
//!
//! 启动:`cargo build --example http_server && \
//!   ./target/debug/examples/http_server`
//!
//! 每个 handler 上方写明它对应哪一条原生语义;整体对应关系见同目录 `README.md`。

use std::collections::BTreeMap;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::time::Duration;

use futures_util::StreamExt;
use serde_json::{Value, json};
use solaris_agent::{
    AgentServer, CancelOptions, Decision, Error, GenerationChannel, InteractiveChannel,
    ServerOptions, Session, SubmitMode, SubmitOptions, UsageQuery, WatchQuery,
    define_generation_channel, define_interactive_channel,
};
use tokio::runtime::Handle;

/// 本参考实现唯一装配的 channel。路由里的 `:channel` 必须是它,否则
/// `AgentServer` 的绑定查找返回 `unknown-channel` 404。
const CHANNEL: &str = "text";
/// 唯一 provider 目录项的 id;channel 的 `provider/model` 身份由它拼出。
const PROVIDER_ID: &str = "gateway";
/// 凭证引用:交给 `resolve_credential` 的不透明名字,不是密钥本身。
const CREDENTIAL_REF: &str = "llm";
/// 请求正文上限。交付层只承载小 JSON 报文,业务输入另有 SDK 自己的上限。
const MAX_BODY: usize = 128 * 1024;
/// SSE 心跳间隔:空闲不等于业务结束,注释行让中间层与客户端都不判定为死连接。
const HEARTBEAT: Duration = Duration::from_secs(15);
/// 读一个请求的最长等待,避免半开连接占住线程。
const READ_TIMEOUT: Duration = Duration::from_secs(30);

/// 单一调用方的固定归属。
///
/// session 与创建它的 principal 绑定,同一数据卷上的重启必须看到同一个值;
/// 真实部署应从自己的 token 派生出 namespace/id/scope,而不是共用一个主体。
fn principal() -> Value {
    json!({"namespace": "solaris-reference", "id": "http"})
}

// ---------------------------------------------------------------------------
// 配置与装配
// ---------------------------------------------------------------------------

struct Config {
    api_token: String,
    llm_key: String,
    endpoint: String,
    model: String,
    context_tokens: u64,
    max_output_tokens: u64,
    data_dir: PathBuf,
    host: String,
    port: u16,
}

/// 必填项:缺一个就不启动,不猜默认凭证或目录。
fn required(name: &str) -> Result<String, String> {
    match std::env::var(name) {
        Ok(value) if !value.is_empty() => Ok(value),
        _ => Err(format!("{name} is required")),
    }
}

/// 正整数环境变量;缺省时用声明的默认值。
fn integer(name: &str, fallback: u64) -> Result<u64, String> {
    match std::env::var(name) {
        Err(_) => Ok(fallback),
        Ok(raw) => match raw.parse::<u64>() {
            Ok(value) if value >= 1 => Ok(value),
            _ => Err(format!("{name} must be a positive integer, got {raw}")),
        },
    }
}

impl Config {
    fn from_env() -> Result<Self, String> {
        let port = integer("PORT", 8080)?;
        let port = u16::try_from(port)
            .ok()
            .filter(|port| *port != 0)
            .ok_or_else(|| format!("PORT must be a TCP port, got {port}"))?;
        Ok(Self {
            api_token: required("SOLARIS_API_TOKEN")?,
            llm_key: required("SOLARIS_LLM_KEY")?,
            endpoint: required("SOLARIS_ENDPOINT")?,
            model: required("SOLARIS_MODEL")?,
            context_tokens: integer("SOLARIS_CONTEXT_TOKENS", 8192)?,
            max_output_tokens: integer("SOLARIS_MAX_OUTPUT_TOKENS", 1024)?,
            data_dir: std::env::var("SOLARIS_DATA_DIR")
                .map_or_else(|_| PathBuf::from("solaris-data"), PathBuf::from),
            host: std::env::var("HOST").unwrap_or_else(|_| "127.0.0.1".to_owned()),
            port,
        })
    }
}

/// 装配一个 generation channel 与它背后的进程内服务。
///
/// `define_generation_channel` 声明模型、指令与输出契约;`AgentServer::create`
/// 冻结声明、解析模型目录并取得数据卷所有权(日志、卷锁、恢复)。两个回调是宿主的
/// 接缝:`authorize` 逐动作裁决,`resolve_credential` 在派发时才交出密钥——本层
/// 两者都最简,因为 bearer token 已经在 HTTP 边界上把请求挡过一次。
fn assembly(config: &Config) -> Result<AgentServer, Error> {
    let llm_key = config.llm_key.clone();
    let channel = define_generation_channel(GenerationChannel {
        name: CHANNEL.to_owned(),
        version: "1".to_owned(),
        model: format!("{PROVIDER_ID}/{}", config.model),
        instructions: "Answer the user message directly and concisely.".to_owned(),
        max_output_tokens: Some(config.max_output_tokens),
        // SDK 的缺省 generation 输出是裸正文;这里发布 `{text}`,让交付层能在它
        // 旁边添加业务字段,而不用改动 channel 声明以外的任何东西。
        read_output: Some(Arc::new(|text: &str, _input: &Value| {
            Ok(json!({ "text": text }))
        })),
        ..Default::default()
    })?;
    let provider = json!({
        "id": PROVIDER_ID,
        "type": "chat-completions",
        "baseUrl": config.endpoint,
        "auth": {"scheme": "bearer", "credentialRef": CREDENTIAL_REF},
        "models": [{
            "id": config.model,
            "contextTokens": config.context_tokens,
            "maxOutputTokens": config.max_output_tokens,
        }],
    });
    AgentServer::create(ServerOptions {
        data_dir: config.data_dir.clone(),
        channels: vec![
            if std::env::var("SOLARIS_INTERACTIVE").as_deref() == Ok("1") {
                define_interactive_channel(InteractiveChannel {
                    name: channel.name,
                    version: channel.version,
                    model: channel.model,
                    instructions: channel.instructions,
                    max_output_tokens: channel.max_output_tokens,
                    ..Default::default()
                })?
                .into()
            } else {
                channel.into()
            },
        ],
        providers: vec![provider],
        authorize: Arc::new(|_access| Decision::Allow),
        resolve_credential: Arc::new(move |_principal, _reference| Ok(llm_key.clone())),
        protocol: None,
        registered_tools: Vec::new(),
        mcp_sources: Vec::new(),
    })
}

// ---------------------------------------------------------------------------
// 运行期上下文
// ---------------------------------------------------------------------------

/// 一次请求要用到的一切:服务、配置与宿主运行时句柄。
///
/// 连接处理跑在自己的标准库线程上(SSE 与阻塞读都不该占住 tokio worker),
/// 所以每一次异步 SDK 调用都经这个 `Handle` 进入运行时;`Handle::block_on` 同时
/// 建立运行时上下文,`Session::submit` 内部的 `tokio::spawn` 因此照常工作。
struct Context {
    server: Arc<AgentServer>,
    handle: Handle,
    config: Config,
}

impl Context {
    /// 打开一个已存在的 session;不存在是 `session-not-found` 404,绝不顺手创建。
    fn open(&self, channel: &str, session_id: &str) -> Result<Arc<Session>, Error> {
        let server = &self.server;
        self.handle
            .block_on(server.open_session(channel, session_id, principal()))
    }

    /// 创建 session,或按原 (channel, sessionId) 返回已登记的原对象。
    fn create(
        &self,
        channel: &str,
        session_id: &str,
        metadata: Option<Value>,
    ) -> Result<(Arc<Session>, bool), Error> {
        let server = &self.server;
        match self.open(channel, session_id) {
            Ok(session) => Ok((session, false)),
            Err(error) if error.code == "session-not-found" => {
                let created = self.handle.block_on(server.create_session(
                    channel,
                    session_id,
                    principal(),
                    metadata,
                ))?;
                Ok((created, true))
            }
            Err(error) => Err(error),
        }
    }
}

/// 冷加载本卷的全部 session,再对每个 session 显式 `recover()`。
///
/// 枚举走 SDK 记录的存储布局(`<dataDir>/<channel>/<sessionId>.jsonl`,也就是
/// `AgentServer` 自己扫的那一层),逐个 `open_session`:它只登记,不创建、不调度、
/// 不恢复。恢复是随后显式的 `Session::recover()`:它按已保存的停止决定、原期限与
/// 当前执行授权处置崩溃留下的中断输入(已有失败判定时重放该判定,否则收成
/// `result-unknown`),并续行可续行的位置——blocked 检查点、workflow/loop 检查点、
/// 挂起在 observe 等待上的 turn。两者都在开始监听之前完成,所以重启的进程不必等
/// 下一个 HTTP 请求才处置崩溃留下的工作。每个 session 各自恢复:一份损坏的日志
/// 不该让其余 session 停摆,也不该让服务起不来。
fn restore_entries(context: &Context) -> Vec<String> {
    let directory = context.config.data_dir.join(CHANNEL);
    let Ok(entries) = std::fs::read_dir(&directory) else {
        return Vec::new();
    };
    let mut session_ids: Vec<String> = entries
        .flatten()
        .filter_map(|entry| {
            let path = entry.path();
            path.extension()
                .is_some_and(|extension| extension == "jsonl")
                .then(|| path.file_stem()?.to_str().map(str::to_owned))?
        })
        .collect();
    session_ids.sort();
    session_ids
}

async fn restore(context: &Context) {
    let mut restored = 0;
    for session_id in restore_entries(context) {
        match context
            .server
            .open_session(CHANNEL, &session_id, principal())
            .await
        {
            Ok(session) => {
                restored += 1;
                if let Err(error) = session.recover() {
                    warn(&format!("recover {CHANNEL}/{session_id}: {}", error.code));
                }
            }
            // 已删除、空或损坏的日志没有可续的工作:跳过,卷仍可服务。
            Err(error) => warn(&format!("skipping {CHANNEL}/{session_id}: {}", error.code)),
        }
    }
    if restored > 0 {
        warn(&format!(
            "restored {restored} session(s) from {}",
            context.config.data_dir.display()
        ));
    }
}

// ---------------------------------------------------------------------------
// 公开投影
// ---------------------------------------------------------------------------

/// 一次输入还占着业务的四个状态;其余状态都已收尾(`completed`/`failed`/
/// `cancelled`/`discarded`)或只是投递位置(`discarded`)。
const OPEN_STATUSES: [&str; 4] = ["accepted", "queued", "running", "blocked"];

/// session 视图加上交付视图必须携带的两个运行事实。
///
/// `active` 表示业务尚未终结:interactive/workflow 的摘要自己声明它,单输入的
/// kind 投影的是输入状态,所以未收尾的几个状态在这里读。停止决定与 cancelled
/// 终态是同一批提交的,静态读因此可以从状态派生 `cancelRequested`。
fn session_body(view: &Value) -> Value {
    let mut body = view.clone();
    let status = view["status"].as_str().unwrap_or("open");
    if body.get("active").is_none() {
        body["active"] = json!(OPEN_STATUSES.contains(&status));
    }
    body["cancelRequested"] = json!(status == "cancelled");
    body
}

/// 一次输入的接纳回执。
///
/// 202 说的是"已接纳待处理"而不是"仍在等待",所以 `status` 与 `progress.phase`
/// 都钉在接纳瞬间的 `accepted`:模型快时,接纳与这次写出之间可能已经开始采样,
/// 重新读输入状态会得到 `generating`,回执就不再是"接纳"而变成调度结果的快照。
/// 首次接纳因此不重读,`cancelRequested` 只能是 false;同一个 requestId 重投返回
/// 原输入的同一份回执,不重新接纳,只按原输入报它是否已被停。
fn receipt_of(request_id: &str, session_id: &str, cancel_requested: bool) -> Value {
    json!({
        "requestId": request_id,
        "sessionId": session_id,
        "status": "accepted",
        "progress": {"phase": "accepted"},
        "cancelRequested": cancel_requested,
    })
}

/// 交付层的输入视图。
///
/// `GET .../inputs/:id` 的字段是三语逐字比较的那一份,所以这里固定投影,而不是
/// 原样透出 SDK 视图:SDK 的错误项自带 `message`(取值随语言不同),kind 专用的
/// 分支/投递字段也不属于这份交付契约。终态才有的 `output` 与失败才有的 `error`
/// 只在 SDK 视图确实带它们时出现;`error` 与传输错误体同形,只留 `code`。
fn input_body(view: &Value) -> Value {
    let mut body = json!({
        "requestId": view["requestId"],
        "sessionId": view["sessionId"],
        "status": view["status"],
        "progress": view["progress"],
        "cancelRequested": view["cancelRequested"],
        "commitSeq": view["commitSeq"],
        "contentVersion": view["contentVersion"],
    });
    if view.get("delivery").is_some() {
        for field in ["delivery", "turnId", "branchId", "historyHead"] {
            if let Some(value) = view.get(field) {
                body[field] = value.clone();
            }
        }
    }
    if let Some(output) = view.get("output") {
        body["output"] = output.clone();
    }
    if let Some(error) = view.get("error") {
        body["error"] = json!({"code": error["code"]});
    }
    body
}

// ---------------------------------------------------------------------------
// HTTP 请求与响应
// ---------------------------------------------------------------------------

struct Request {
    method: String,
    path: String,
    query: BTreeMap<String, String>,
    /// 头名统一小写;本层只用到 `authorization`,但保留整份便于读取方改造。
    headers: BTreeMap<String, String>,
    body: Vec<u8>,
}

impl Request {
    fn header(&self, name: &str) -> Option<&str> {
        self.headers.get(name).map(String::as_str)
    }
}

enum ReadFailure {
    /// 对端在发出完整请求前就关了连接;没有可答的对象。
    Closed,
    /// 请求行或头不是合法 HTTP/1.x。
    Malformed,
    /// 正文超过交付层上限。
    TooLarge,
}

/// 读一个完整请求:请求行、头、可选正文。
///
/// 只支持本参考实现需要的那部分 HTTP/1.x——一行请求行、若干头、`Content-Length`
/// 定的正文——并总是答 `Connection: close`,所以不需要 keep-alive 或管道。
fn read_request(stream: &TcpStream) -> Result<Request, ReadFailure> {
    let _ = stream.set_read_timeout(Some(READ_TIMEOUT));
    let mut reader = BufReader::new(stream);
    let mut line = String::new();
    if reader
        .read_line(&mut line)
        .map_err(|_| ReadFailure::Malformed)?
        == 0
    {
        return Err(ReadFailure::Closed);
    }
    let mut parts = line.trim_end().split(' ');
    let (Some(method), Some(target)) = (parts.next(), parts.next()) else {
        return Err(ReadFailure::Malformed);
    };
    let (method, target) = (method.to_owned(), target.to_owned());
    let (path, query) = match target.split_once('?') {
        Some((path, query)) => (path.to_owned(), query_of(query)),
        None => (target, BTreeMap::new()),
    };
    let mut length = 0;
    let mut headers = BTreeMap::new();
    loop {
        let mut header = String::new();
        if reader
            .read_line(&mut header)
            .map_err(|_| ReadFailure::Malformed)?
            == 0
        {
            return Err(ReadFailure::Malformed);
        }
        let header = header.trim_end();
        if header.is_empty() {
            break;
        }
        let Some((name, value)) = header.split_once(':') else {
            return Err(ReadFailure::Malformed);
        };
        let value = value.trim().to_owned();
        if name.eq_ignore_ascii_case("content-length") {
            length = value.parse::<usize>().map_err(|_| ReadFailure::Malformed)?;
        }
        headers.insert(name.trim().to_ascii_lowercase(), value);
    }
    if length > MAX_BODY {
        return Err(ReadFailure::TooLarge);
    }
    let mut body = vec![0; length];
    reader
        .read_exact(&mut body)
        .map_err(|_| ReadFailure::Malformed)?;
    Ok(Request {
        method,
        path,
        query,
        headers,
        body,
    })
}

/// 把查询串读成键值表。本层不做百分号解码:它承载的 id 与游标都是 ASCII 记号的
/// 原样传递,真实交付层应按自己的编码约定解析。
fn query_of(query: &str) -> BTreeMap<String, String> {
    query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| match pair.split_once('=') {
            Some((name, value)) => (name.to_owned(), value.to_owned()),
            None => (pair.to_owned(), String::new()),
        })
        .collect()
}

/// 一个 handler 的结果:要么交一份响应,要么已经把整段流写进连接。
enum Outcome {
    Body {
        status: u16,
        headers: Vec<(&'static str, String)>,
        body: Value,
    },
    Empty {
        status: u16,
    },
    /// SSE:头与事件都已写出,连接到此为止。
    Streamed,
}

fn json_out(status: u16, body: Value) -> Outcome {
    Outcome::Body {
        status,
        headers: Vec::new(),
        body,
    }
}

impl Outcome {
    fn with_header(mut self, name: &'static str, value: String) -> Self {
        if let Outcome::Body { headers, .. } = &mut self {
            headers.push((name, value));
        }
        self
    }
}

fn reason(status: u16) -> &'static str {
    match status {
        200 => "OK",
        201 => "Created",
        202 => "Accepted",
        204 => "No Content",
        400 => "Bad Request",
        401 => "Unauthorized",
        403 => "Forbidden",
        404 => "Not Found",
        405 => "Method Not Allowed",
        409 => "Conflict",
        413 => "Content Too Large",
        415 => "Unsupported Media Type",
        429 => "Too Many Requests",
        500 => "Internal Server Error",
        503 => "Service Unavailable",
        _ => "Unknown",
    }
}

/// 写响应头。每个响应都带 `Cache-Control: no-store`:交付面只描述可变的已提交
/// 事实,任何一层缓存都不该重放它。
fn write_head(
    stream: &TcpStream,
    status: u16,
    content_type: &str,
    length: Option<usize>,
    headers: &[(&'static str, String)],
) -> std::io::Result<()> {
    let mut head = format!(
        "HTTP/1.1 {} {}\r\nContent-Type: {content_type}\r\nCache-Control: no-store\r\nConnection: close\r\n",
        status,
        reason(status),
    );
    if let Some(length) = length {
        head.push_str(&format!("Content-Length: {length}\r\n"));
    }
    for (name, value) in headers {
        head.push_str(&format!("{name}: {value}\r\n"));
    }
    head.push_str("\r\n");
    let mut handle = stream;
    handle.write_all(head.as_bytes())?;
    handle.flush()
}

fn respond_json(
    stream: &TcpStream,
    status: u16,
    headers: &[(&'static str, String)],
    body: &Value,
) -> std::io::Result<()> {
    let body = serde_json::to_vec(body)
        .unwrap_or_else(|_| b"{\"error\":{\"code\":\"internal-error\"}}".to_vec());
    write_head(
        stream,
        status,
        "application/json; charset=utf-8",
        Some(body.len()),
        headers,
    )?;
    let mut handle = stream;
    handle.write_all(&body)?;
    handle.flush()
}

/// 无正文成功(204):只有状态行与 no-store。
fn respond_empty(stream: &TcpStream, status: u16) -> std::io::Result<()> {
    write_head(stream, status, "application/json; charset=utf-8", None, &[])?;
    let mut handle = stream;
    handle.flush()
}

/// 把一次失败投影成 SDK 自己的错误词汇。
///
/// `Error` 带着稳定 code 与 HTTP 中性的状态提示,所以正文就是
/// `{"error":{"code"}}`:不写 `message`——SDK 的 `message` 在三种语言里取值不同
/// (空串或 code 的文本形式),带进响应会让同一个失败在交付面长得不一样,而宿主
/// 真正需要的是可判别的 `code`。记录里有 details 时一并带上,诊断的位置是
/// `details` 而不是文本消息。
fn respond_error(stream: &TcpStream, error: &Error) {
    let mut body = json!({"code": error.code});
    if let Some(details) = &error.details {
        body["details"] = details.clone();
    }
    let _ = respond_json(stream, error.status, &[], &json!({ "error": body }));
}

fn fail(code: &'static str, status: u16) -> Error {
    Error::new(code, status)
}

// ---------------------------------------------------------------------------
// 请求处理
// ---------------------------------------------------------------------------

/// 认证、路由、分派一条请求;每个响应都是 no-store。
fn handle_connection(stream: TcpStream, context: Arc<Context>) {
    let request = match read_request(&stream) {
        Ok(request) => request,
        Err(ReadFailure::Closed) => return,
        Err(ReadFailure::Malformed) => {
            let _ = respond_error(&stream, &fail("invalid-request", 400));
            return;
        }
        Err(ReadFailure::TooLarge) => {
            let _ = respond_error(&stream, &fail("body-too-large", 413));
            return;
        }
    };
    if !authenticated(&stream, &request, &context.config.api_token) {
        return;
    }
    match dispatch(&stream, &request, &context) {
        Ok(Outcome::Body {
            status,
            headers,
            body,
        }) => {
            let _ = respond_json(&stream, status, &headers, &body);
        }
        Ok(Outcome::Empty { status }) => {
            let _ = respond_empty(&stream, status);
        }
        Ok(Outcome::Streamed) => {}
        Err(error) => respond_error(&stream, &error),
    }
}

/// 常量时间比较 `Authorization: Bearer <token>`。
///
/// 认证属于参考层自己补充的约定:SDK 不产出 401,这里用 `unauthenticated`。
fn authenticated(stream: &TcpStream, request: &Request, expected: &str) -> bool {
    let presented = request
        .header("authorization")
        .and_then(|value| value.strip_prefix("Bearer "));
    let ok = presented.is_some_and(|presented| {
        let presented = presented.as_bytes();
        let expected = expected.as_bytes();
        presented.len() == expected.len()
            && presented
                .iter()
                .zip(expected)
                .fold(0u8, |difference, (left, right)| difference | (left ^ right))
                == 0
    });
    if !ok {
        let _ = respond_error(stream, &fail("unauthenticated", 401));
    }
    ok
}

/// 一条路由的形态;`Allow` 与它一一对应。
enum Route<'a> {
    Sessions {
        channel: &'a str,
    },
    Session {
        channel: &'a str,
        session_id: &'a str,
    },
    Inputs {
        channel: &'a str,
        session_id: &'a str,
    },
    Input {
        channel: &'a str,
        session_id: &'a str,
        request_id: &'a str,
    },
    Events {
        channel: &'a str,
        session_id: &'a str,
        request_id: &'a str,
    },
    Usage {
        channel: &'a str,
        session_id: &'a str,
    },
    Cancellations {
        channel: &'a str,
        session_id: &'a str,
    },
    SafePoints {
        channel: &'a str,
        session_id: &'a str,
    },
    Rewinds {
        channel: &'a str,
        session_id: &'a str,
    },
    Compactions {
        channel: &'a str,
        session_id: &'a str,
    },
}

impl Route<'_> {
    fn allowed(&self) -> &'static [&'static str] {
        match self {
            Route::Sessions { .. } => &["GET"],
            Route::Session { .. } => &["GET", "PUT", "DELETE"],
            Route::Inputs { .. }
            | Route::Cancellations { .. }
            | Route::Rewinds { .. }
            | Route::Compactions { .. } => &["POST"],
            Route::Input { .. }
            | Route::Events { .. }
            | Route::Usage { .. }
            | Route::SafePoints { .. } => &["GET"],
        }
    }
}

/// 把一条原始路径映射成资源;分不出形态时是 `not-found` 404。
fn resolve(path: &str) -> Option<Route<'_>> {
    let parts: Vec<&str> = path.split('/').filter(|part| !part.is_empty()).collect();
    if parts.len() < 3 || parts[0] != "channels" || parts[2] != "sessions" {
        return None;
    }
    let channel = parts[1];
    match parts.get(3) {
        None => Some(Route::Sessions { channel }),
        Some(session_id) => resolve_rest(channel, session_id, &parts[4..]),
    }
}

fn resolve_rest<'a>(channel: &'a str, session_id: &'a str, rest: &[&'a str]) -> Option<Route<'a>> {
    match rest {
        [] => Some(Route::Session {
            channel,
            session_id,
        }),
        ["inputs"] => Some(Route::Inputs {
            channel,
            session_id,
        }),
        ["usage"] => Some(Route::Usage {
            channel,
            session_id,
        }),
        ["cancellations"] => Some(Route::Cancellations {
            channel,
            session_id,
        }),
        ["safe-points"] => Some(Route::SafePoints {
            channel,
            session_id,
        }),
        ["rewinds"] => Some(Route::Rewinds {
            channel,
            session_id,
        }),
        ["compactions"] => Some(Route::Compactions {
            channel,
            session_id,
        }),
        ["inputs", request_id] => Some(Route::Input {
            channel,
            session_id,
            request_id,
        }),
        ["inputs", request_id, "events"] => Some(Route::Events {
            channel,
            session_id,
            request_id,
        }),
        _ => None,
    }
}

fn dispatch(stream: &TcpStream, request: &Request, context: &Context) -> Result<Outcome, Error> {
    let Some(route) = resolve(&request.path) else {
        return Err(fail("not-found", 404));
    };
    let allowed = route.allowed();
    if !allowed.contains(&request.method.as_str()) {
        // 405 属于交付层自己补充的约定:SDK 不为此产出 code,但 `Allow` 是必须的。
        let mut outcome = json_out(405, json!({"error": {"code": "method-not-allowed"}}));
        outcome = outcome.with_header("Allow", allowed.join(", "));
        return Ok(outcome);
    }
    match route {
        Route::Sessions { channel } => list_sessions(context, request, channel),
        Route::Session {
            channel,
            session_id,
        } => session_root(request, context, channel, session_id),
        Route::Inputs {
            channel,
            session_id,
        } => submit_input(context, request, channel, session_id),
        Route::Input {
            channel,
            session_id,
            request_id,
        } => read_input(context, channel, session_id, request_id),
        Route::Events {
            channel,
            session_id,
            request_id,
        } => stream_events(stream, context, channel, session_id, request_id),
        Route::Usage {
            channel,
            session_id,
        } => read_usage(context, request, channel, session_id),
        Route::Cancellations {
            channel,
            session_id,
        } => cancel(context, request, channel, session_id),
        Route::SafePoints {
            channel,
            session_id,
        } => read_safe_points(context, request, channel, session_id),
        Route::Rewinds {
            channel,
            session_id,
        } => rewind(context, request, channel, session_id),
        Route::Compactions {
            channel,
            session_id,
        } => compact(context, request, channel, session_id),
    }
}

// ---------------------------------------------------------------------------
// Handler:session 资源
// ---------------------------------------------------------------------------

/// `GET /channels/:channel/sessions` —— `AgentServer::list_sessions`。
///
/// 它已经是授权的只读列举(逐项复核当前 read),本层只做有界分页与投影。列举
/// 不恢复、不调度、不创建。`cursor` 是上一页给出的偏移量;真实交付层可以换成
/// 绑定原快照的游标,这里保持最小。
fn list_sessions(context: &Context, request: &Request, channel: &str) -> Result<Outcome, Error> {
    let limit = match request.query.get("limit") {
        None => 50,
        Some(raw) => raw.parse::<u64>().map_err(|_| invalid_input())?,
    };
    if !(1..=200).contains(&limit) {
        return Err(invalid_input());
    }
    let start = match request.query.get("cursor") {
        None => 0,
        Some(raw) => raw
            .parse::<usize>()
            .map_err(|_| fail("invalid-cursor", 400))?,
    };
    let views = context.server.list_sessions(channel, &principal())?;
    if start > views.len() {
        return Err(fail("invalid-cursor", 400));
    }
    let end = start.saturating_add(limit as usize).min(views.len());
    let items: Vec<Value> = views[start..end].iter().map(session_body).collect();
    let next = (end < views.len()).then(|| json!(end.to_string()));
    Ok(json_out(200, json!({ "items": items, "nextCursor": next })))
}

/// session 根路径。`GET` 是 `Session::view`;`PUT` 是 `create_session` 的幂等
/// 创建;`DELETE` 是 `AgentServer::delete_session`(只删静止 session)。
fn session_root(
    request: &Request,
    context: &Context,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    match request.method.as_str() {
        "PUT" => {
            let body = read_json(request)?;
            only_keys(&body, &["metadata"])?;
            // `open_session` 是存在性探针:它从不创建,所以只有第一次 PUT 会
            // 回答 201 与 `Location`,之后的重投都是同一个对象的 200。
            let metadata = body
                .get("metadata")
                .filter(|value| !value.is_null())
                .cloned();
            let (session, created) = context.create(channel, session_id, metadata)?;
            let body = session_body(&session.view()?);
            Ok(json_out(if created { 201 } else { 200 }, body)
                .with_header("Location", request.path.clone()))
        }
        "DELETE" => {
            // 删除用 session 自己绑定的主体授权,忙碌时 `session-busy` 拒绝,
            // 不隐式取消、停止或修改它的工作。
            context.server.delete_session(channel, session_id)?;
            Ok(Outcome::Empty { status: 204 })
        }
        _ => {
            let session = context.open(channel, session_id)?;
            Ok(json_out(200, session_body(&session.view()?)))
        }
    }
}

// ---------------------------------------------------------------------------
// Handler:输入
// ---------------------------------------------------------------------------

/// `POST /channels/:channel/sessions/:id/inputs` —— `Session::submit`。
///
/// 新 requestId 是 202 + `Location <path>/<requestId>`;同一 requestId 重投是
/// 200,返回原回执。本层只先读一次已提交的输入来决定用哪个状态码:真正的幂等
/// 由 SDK 的接纳入口保证——同 ID 重投返回原句柄,不重新校验、不以新正文覆盖。
fn submit_input(
    context: &Context,
    request: &Request,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let body = read_json(request)?;
    only_keys(
        &body,
        &["requestId", "content", "mode", "branchId", "turnId"],
    )?;
    let request_id = body["requestId"].as_str().ok_or_else(invalid_input)?;
    if let Some(existing) = session.find_input(request_id)? {
        let cancelled = existing["cancelRequested"].as_bool().unwrap_or(false);
        return Ok(json_out(200, receipt_of(request_id, session_id, cancelled)));
    }
    let content = body["content"].as_str().ok_or_else(invalid_input)?;
    let mode = match body.get("mode") {
        None | Some(Value::Null) => None,
        Some(Value::String(mode)) => match mode.as_str() {
            "followUp" => {
                if session.view()?["kind"] != "interactive" {
                    return Err(fail("unsupported-capability", 400));
                }
                Some(SubmitMode::FollowUp)
            }
            "steer" => {
                if session.view()?["kind"] != "interactive" {
                    return Err(fail("unsupported-capability", 400));
                }
                Some(SubmitMode::Steer)
            }
            "interrupt" => Some(SubmitMode::Interrupt),
            _ => return Err(invalid_input()),
        },
        Some(_) => return Err(invalid_input()),
    };
    if mode == Some(SubmitMode::Interrupt)
        && body
            .get("branchId")
            .and_then(Value::as_str)
            .filter(|branch| !branch.is_empty())
            .is_none()
    {
        return Err(fail("invalid-branch-id", 400));
    }
    let turn_id = match body.as_object().and_then(|obj| obj.get("turnId")) {
        None => None,
        Some(Value::String(turn_id)) => Some(turn_id.as_str()),
        Some(_) => return Err(invalid_input()),
    };
    let branch_id = match body.get("branchId") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_str().ok_or_else(invalid_input)?),
    };
    let handle = &context.handle;
    handle.block_on(async {
        session.submit_with_options(
            request_id,
            content,
            SubmitOptions {
                branch_id,
                turn_id,
                mode,
                submitter: None,
            },
        )
    })?;
    // 回执是接纳瞬间的快照,提交成功后不再读回输入状态:否则模型快时
    // `progress.phase` 已经推进到 `generating`,回执就不再是 `accepted`。
    Ok(json_out(202, receipt_of(request_id, session_id, false))
        .with_header("Location", format!("{}/{request_id}", request.path)))
}

/// `GET .../inputs/:requestId` —— `Session::find_input`。
///
/// 提交后的输入仍可按原 requestId 读取最终进度:业务失败的输入是 200 + `status`/
/// `error` 快照,只有未知输入才是 404。视图经 `input_body` 投影成三语一致的
/// 字段集(含 `commitSeq`/`contentVersion`,终态才有 `output`)。
fn read_input(
    context: &Context,
    channel: &str,
    session_id: &str,
    request_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let view = session
        .find_input(request_id)?
        .ok_or_else(|| fail("input-not-found", 404))?;
    Ok(json_out(200, input_body(&view)))
}

/// `GET .../usage[?requestId=]` —— `Session::usage`。
///
/// 读取在 SDK 入口一次固定快照并按当前授权复核,本层不做预检查、不补采样。
fn read_usage(
    context: &Context,
    request: &Request,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    for key in request.query.keys() {
        if key != "requestId" && key != "investigationRef" {
            return Err(fail("invalid-usage-scope", 400));
        }
    }
    let query = UsageQuery {
        request_id: request.query.get("requestId").map(String::as_str),
        investigation_ref: request.query.get("investigationRef").map(String::as_str),
    };
    Ok(json_out(200, session.usage(query)?))
}

// ---------------------------------------------------------------------------
// Handler:取消与时间线
// ---------------------------------------------------------------------------

/// `POST .../cancellations` —— `Session::cancel` / `Session::cancel_turn`。
///
/// 取消保存停止决定并在同一批收掉被点名的输入,然后协作取消在途等待点;先提交
/// 的终态原样返回,不回滚。`branchId` 绑定原分支,`turnId` 点名精确 turn;
/// generation 没有 turn,也不接受 timeline 分支,两者按 kind 拒绝。
fn cancel(
    context: &Context,
    request: &Request,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let body = read_json(request)?;
    only_keys(&body, &["turnId", "branchId"])?;
    let turn = match body.get("turnId") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_str().ok_or_else(invalid_input)?),
    };
    let branch = match body.get("branchId") {
        None | Some(Value::Null) => None,
        Some(value) => Some(value.as_str().ok_or_else(invalid_input)?),
    };
    let options = CancelOptions {
        branch_id: branch,
        ..CancelOptions::default()
    };
    let handle = &context.handle;
    let receipt = match turn {
        Some(turn) => handle.block_on(session.cancel_turn(turn, options))?,
        None => handle.block_on(session.cancel(options))?,
    };
    Ok(json_out(200, receipt))
}

/// `GET .../safe-points` —— `Session::safe_points`。
///
/// generation 没有分叉能力,SDK 在任何授权之前就按 kind 拒绝
/// `unsupported-capability` 400,所以这里直接把它透传出去。
fn read_safe_points(
    context: &Context,
    request: &Request,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let limit = match request.query.get("limit") {
        None => None,
        Some(raw) => Some(raw.parse::<u64>().map_err(|_| invalid_input())?),
    };
    let view = session.safe_points(
        request.query.get("branchId").map(String::as_str),
        request.query.get("cursor").map(String::as_str),
        limit,
    )?;
    Ok(json_out(200, view))
}

/// `POST .../rewinds` —— `Session::rewind`。
///
/// `{operationId, pointId, expectedHead:{branchId, head}}`;首次 201、幂等 200。
/// generation/loop 同样按 kind 拒绝 `unsupported-capability` 400。
fn rewind(
    context: &Context,
    request: &Request,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let body = read_json(request)?;
    only_keys(&body, &["operationId", "pointId", "expectedHead"])?;
    let operation_id = body["operationId"].as_str().ok_or_else(invalid_input)?;
    let point_id = body["pointId"].as_str().ok_or_else(invalid_input)?;
    let head = &body["expectedHead"];
    let branch_id = head["branchId"].as_str().ok_or_else(invalid_input)?;
    let target = head["head"].as_str().ok_or_else(invalid_input)?;
    let receipt = session.rewind(operation_id, point_id, branch_id, target)?;
    let created = receipt["created"].as_bool().unwrap_or(false);
    Ok(json_out(if created { 201 } else { 200 }, receipt))
}

/// `POST .../compactions` —— `Session::compact`。
///
/// `{operationId, expectedHead:{branchId, head}}`;首次 201、幂等 200,响应体剥离交付标志 `created`。
/// 非 interactive 按 kind 拒绝 `unsupported-capability` 400。
fn compact(
    context: &Context,
    request: &Request,
    channel: &str,
    session_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let body = read_json_value(request)?;
    let check_kind_first = |fallback: Error| -> Error {
        match context.handle.block_on(session.compact("", &Value::Null)) {
            Err(error) if error.code != "invalid-request-id" => error,
            _ => fallback,
        }
    };
    if let Err(error) = only_keys(&body, &["operationId", "expectedHead"]) {
        return Err(check_kind_first(error));
    }
    let Some(object) = body.as_object() else {
        return Err(check_kind_first(invalid_input()));
    };
    if !object.contains_key("operationId") || !object.contains_key("expectedHead") {
        return Err(check_kind_first(invalid_input()));
    }
    let Some(operation_id) = object["operationId"].as_str() else {
        return Err(check_kind_first(fail("invalid-request-id", 400)));
    };
    let mut receipt = context
        .handle
        .block_on(session.compact(operation_id, &object["expectedHead"]))?;
    let created = receipt
        .as_object_mut()
        .and_then(|obj| obj.remove("created"))
        .and_then(|value| value.as_bool())
        .unwrap_or(false);
    Ok(json_out(if created { 201 } else { 200 }, receipt))
}

// ---------------------------------------------------------------------------
// Handler:输入观察流(SSE)
// ---------------------------------------------------------------------------

/// `GET .../inputs/:requestId/events` —— `Session::watch`。
///
/// 首个事件永远是 `snapshot`(注册时刻的 InputView),终态事件是 `result`,
/// 之后观察自己结束——所以一个完整的输入不会再长出 `delta`。`watch` 只读已提交
/// 事实:drop 掉 `WatchStream` 就注销观察者,客户端断连因此既不取消、也不停止、
/// 不恢复它在看的那份工作。
///
/// 首个事件在写任何响应头之前取到:未知输入或初始授权拒绝仍是一份 JSON 错误,
/// 而不是半段 SSE。
fn stream_events(
    stream: &TcpStream,
    context: &Context,
    channel: &str,
    session_id: &str,
    request_id: &str,
) -> Result<Outcome, Error> {
    let session = context.open(channel, session_id)?;
    let mut events = session.watch(WatchQuery {
        conversation_id: None,
        request_id: Some(request_id),
    })?;
    let first = match context.handle.block_on(events.next()) {
        Some(Ok(value)) => value,
        Some(Err(error)) => return Err(error),
        None => return Err(fail("input-not-found", 404)),
    };
    if write_sse_head(stream).is_err() || write_event(stream, &first).is_err() {
        return Ok(Outcome::Streamed);
    }
    if first["type"] == "result" {
        return Ok(Outcome::Streamed);
    }
    loop {
        let next = context.handle.block_on(async {
            tokio::select! {
                event = events.next() => Step::Event(event),
                () = tokio::time::sleep(HEARTBEAT) => Step::Heartbeat,
            }
        });
        match next {
            // 观察结束(终态已交付)或本条观察被结束:流到此为止。
            Step::Event(None) | Step::Event(Some(Err(_))) => break,
            Step::Event(Some(Ok(value))) => {
                let terminal = value["type"] == "result";
                if write_event(stream, &value).is_err() || terminal {
                    break;
                }
            }
            Step::Heartbeat => {
                // 断连只是结束这条观察:不取消、不追加记录、不留计时器。
                if peer_closed(stream) || keep_alive(stream).is_err() {
                    break;
                }
            }
        }
    }
    Ok(Outcome::Streamed)
}

enum Step {
    Event(Option<Result<Value, Error>>),
    Heartbeat,
}

fn write_sse_head(stream: &TcpStream) -> std::io::Result<()> {
    let head = concat!(
        "HTTP/1.1 200 OK\r\n",
        "Content-Type: text/event-stream; charset=utf-8\r\n",
        "Cache-Control: no-store\r\n",
        "Connection: close\r\n",
        "X-Accel-Buffering: no\r\n",
        "\r\n",
    );
    let mut handle = stream;
    handle.write_all(head.as_bytes())?;
    handle.flush()
}

/// 一帧标准 SSE:`event: <type>` + 单行 JSON 的 `data:` + 空行。
fn write_event(stream: &TcpStream, value: &Value) -> std::io::Result<()> {
    let kind = value["type"].as_str().unwrap_or("message");
    let data = serde_json::to_string(value).unwrap_or_else(|_| "{}".to_owned());
    let mut handle = stream;
    handle.write_all(format!("event: {kind}\ndata: {data}\n\n").as_bytes())?;
    handle.flush()
}

fn keep_alive(stream: &TcpStream) -> std::io::Result<()> {
    let mut handle = stream;
    handle.write_all(b": keep-alive\n\n")?;
    handle.flush()
}

/// 对端是否已经关闭:非阻塞地窥一眼,读到 EOF 就是断连。
fn peer_closed(stream: &TcpStream) -> bool {
    if stream.set_nonblocking(true).is_err() {
        return false;
    }
    let mut byte = [0u8; 1];
    let closed = matches!(stream.peek(&mut byte), Ok(0));
    let _ = stream.set_nonblocking(false);
    closed
}

// ---------------------------------------------------------------------------
// 请求体
// ---------------------------------------------------------------------------

fn invalid_input() -> Error {
    fail("invalid-input", 400)
}

/// 读一个 JSON object 正文;空正文等于 `{}`。
fn read_json_value(request: &Request) -> Result<Value, Error> {
    if request.body.is_empty() {
        return Ok(json!({}));
    }
    serde_json::from_slice(&request.body).map_err(|_| fail("invalid-json", 415))
}

fn read_json(request: &Request) -> Result<Value, Error> {
    let value = read_json_value(request)?;
    if !value.is_object() {
        return Err(fail("invalid-json", 415));
    }
    Ok(value)
}

/// 拒绝路由没有声明的字段:交付层不把没读的输入当成已理解。
fn only_keys(body: &Value, allowed: &[&str]) -> Result<(), Error> {
    for key in body
        .as_object()
        .into_iter()
        .flat_map(|object| object.keys())
    {
        if !allowed.contains(&key.as_str()) {
            return Err(invalid_input());
        }
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// 进程生命周期
// ---------------------------------------------------------------------------

fn warn(message: &str) {
    eprintln!("http-server: {message}");
}

#[tokio::main]
async fn main() -> ExitCode {
    let config = match Config::from_env() {
        Ok(config) => config,
        Err(message) => {
            warn(&message);
            return ExitCode::FAILURE;
        }
    };
    let server = match assembly(&config) {
        Ok(server) => Arc::new(server),
        Err(error) => {
            warn(&format!("assembly failed: {}", error.code));
            return ExitCode::FAILURE;
        }
    };
    let context = Arc::new(Context {
        server,
        handle: Handle::current(),
        config,
    });
    restore(&context).await;
    let listener = match TcpListener::bind((context.config.host.as_str(), context.config.port)) {
        Ok(listener) => listener,
        Err(error) => {
            warn(&format!(
                "bind {}:{}: {error}",
                context.config.host, context.config.port
            ));
            return ExitCode::FAILURE;
        }
    };
    warn(&format!(
        "listening on http://{}:{} (channel {CHANNEL})",
        context.config.host, context.config.port,
    ));
    // 接受循环是阻塞 I/O:交给一个专用阻塞线程,每个连接再各自一条线程。
    let accept = tokio::task::spawn_blocking(move || accept_loop(listener, context));
    let _ = accept.await;
    ExitCode::SUCCESS
}

fn accept_loop(listener: TcpListener, context: Arc<Context>) {
    for stream in listener.incoming() {
        match stream {
            Ok(stream) => {
                let context = Arc::clone(&context);
                std::thread::spawn(move || handle_connection(stream, context));
            }
            Err(error) => warn(&format!("accept failed: {error}")),
        }
    }
}
