use std::{pin::Pin, sync::Arc, time::Duration};

use async_trait::async_trait;
use axum::{
    Router,
    body::{Body, Bytes, to_bytes},
    extract::State,
    http::{HeaderMap, HeaderValue, Method, Request, StatusCode, header},
    response::{IntoResponse, Response},
};
use futures_util::StreamExt;
use serde_json::{Map, Value, json};
use tokio::time::{Instant, MissedTickBehavior, interval_at};

use crate::{
    core::{
        AgentServer, CancelOptions, HistoryOptions, InputOptions, RebindOptions, RewindOptions,
        SafePointsOptions, Session,
    },
    error::{Error, Result},
};

const MAX_BODY: usize = 128 * 1024;
const DEFAULT_LIMIT: usize = 50;

#[async_trait]
pub trait Authenticator: Send + Sync {
    async fn authenticate(&self, headers: HeaderMap) -> Result<Option<Value>>;
}

#[derive(Clone)]
struct AppState {
    core: AgentServer,
    authenticate: Arc<dyn Authenticator>,
}

pub fn create_http_router(core: AgentServer, authenticate: Arc<dyn Authenticator>) -> Router {
    Router::new()
        .fallback(handle)
        .with_state(AppState { core, authenticate })
}

async fn handle(State(state): State<AppState>, request: Request<Body>) -> Response {
    match route(state, request).await {
        Ok(response) => response,
        Err(error) => error_response(error),
    }
}

async fn route(state: AppState, request: Request<Body>) -> Result<Response> {
    let headers = request.headers().clone();
    let principal = identity(&state, headers.clone()).await?;
    let url = request.uri().clone();
    let parts = decode_path(url.path())?;
    if parts.len() < 3 || parts.len() > 7 || parts[0] != "channels" || parts[2] != "sessions" {
        return Err(Error::new("not-found", 404));
    }
    let channel = parts[1].as_str();
    let session_id = parts.get(3).map(String::as_str);
    let resource = parts.get(4).map(String::as_str);
    let request_id = parts.get(5).map(String::as_str);
    let events = parts.get(6).map(String::as_str);
    let method = request.method();
    let allowed: &[Method] = match (session_id, resource, request_id, events) {
        (None, _, _, _) => &[Method::GET],
        (Some(_), None, _, _) => &[Method::GET, Method::PUT, Method::DELETE],
        (Some(_), Some("inputs"), None, _) => &[Method::GET, Method::POST],
        (Some(_), Some("inputs"), Some(_), None | Some("events")) => &[Method::GET],
        (Some(_), Some("responses"), Some(_), None) => &[Method::GET],
        (Some(_), Some("messages" | "usage" | "context"), None, None) => &[Method::GET],
        (Some(_), Some("activity" | "events"), None, None) => &[Method::GET],
        (Some(_), Some("configuration"), None, None) => &[Method::GET, Method::PUT],
        (Some(_), Some("rebind"), None, None) => &[Method::POST],
        (Some(_), Some("cancellations" | "rewinds"), None, None) => &[Method::POST],
        (Some(_), Some("safe-points"), None, None) => &[Method::GET],
        _ => &[],
    };
    if allowed.is_empty() {
        return Err(Error::new("not-found", 404));
    }
    if !allowed.contains(method) {
        let mut response = error_response(Error::new("method-not-allowed", 405));
        let value = allowed
            .iter()
            .map(Method::as_str)
            .collect::<Vec<_>>()
            .join(", ");
        response
            .headers_mut()
            .insert(header::ALLOW, HeaderValue::from_str(&value).unwrap());
        return Ok(response);
    }

    let query = url.query().map(parse_query).unwrap_or_default();
    if matches!(resource, Some("activity" | "events"))
        && (query.keys().any(|key| key != "conversationId")
            || query.values().any(String::is_empty)
            || url.query().map_or(0, |q| q.split('&').count()) != query.len())
    {
        return Err(Error::new("invalid-activity-scope", 400));
    }
    if resource == Some("configuration") && !query.is_empty() {
        return Err(Error::new("invalid-configuration", 400));
    }
    if resource == Some("responses") && !query.is_empty() {
        return Err(Error::new("invalid-request", 400));
    }
    if resource == Some("context")
        && (query.keys().any(|key| key != "requestRef")
            || query.values().any(String::is_empty)
            || !query.contains_key("requestRef")
            || url.query().map_or(0, |q| q.split('&').count()) != query.len())
    {
        return Err(Error::new("invalid-context-scope", 400));
    }
    if resource == Some("rebind")
        && (!query.is_empty() || url.query().map_or(0, |q| q.split('&').count()) != query.len())
    {
        return Err(Error::new("invalid-rebind", 400));
    }
    let Some(session_id) = session_id else {
        let limit = query
            .get("limit")
            .map(|v| query_usize(v))
            .unwrap_or(DEFAULT_LIMIT);
        let cursor = query.get("cursor").map(String::as_str);
        let value = state
            .core
            .list_sessions(channel, principal, limit, cursor)
            .await?;
        return Ok(json_response(StatusCode::OK, value));
    };

    if method == Method::PUT && resource.is_none() {
        let value = read_object(request).await?;
        require_keys(&value, &["metadata"])?;
        let metadata = match value.get("metadata") {
            None => None,
            Some(metadata) if metadata.is_object() => Some(metadata.clone()),
            Some(_) => return Err(Error::new("invalid-metadata", 400)),
        };
        let session = state
            .core
            .create_session(channel, session_id, principal, metadata)
            .await?;
        let status = if session.created {
            StatusCode::CREATED
        } else {
            StatusCode::OK
        };
        let mut response = json_response(status, session.view().await?);
        if session.created {
            response.headers_mut().insert(
                header::LOCATION,
                HeaderValue::from_str(url.path())
                    .map_err(|_| Error::new("invalid-request", 400))?,
            );
        }
        return Ok(response);
    }
    if method == Method::DELETE && resource.is_none() {
        state
            .core
            .delete_session(channel, session_id, principal)
            .await?;
        let mut response = StatusCode::NO_CONTENT.into_response();
        response
            .headers_mut()
            .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        return Ok(response);
    }

    let session = if (resource == Some("configuration") && method == Method::PUT)
        || (resource == Some("rebind") && method == Method::POST)
    {
        state
            .core
            .open_with_access(channel, session_id, principal.clone(), "configure")
            .await?
    } else if resource == Some("usage") {
        if query
            .keys()
            .any(|key| !["requestId", "investigationRef"].contains(&key.as_str()))
            || query.contains_key("investigationRef") && !query.contains_key("requestId")
            || query.values().any(String::is_empty)
            || url.query().map_or(0, |q| q.split('&').count()) != query.len()
        {
            return Err(Error::new("invalid-usage-scope", 400));
        }
        state
            .core
            .open_session(channel, session_id, principal.clone())
            .await?
    } else if resource == Some("context") {
        state
            .core
            .open_session(channel, session_id, principal.clone())
            .await?
    } else if resource == Some("cancellations") {
        state
            .core
            .open_with_access(channel, session_id, principal.clone(), "cancel")
            .await?
    } else if resource == Some("rewinds") {
        state
            .core
            .open_with_access(channel, session_id, principal.clone(), "rewind")
            .await?
    } else {
        state
            .core
            .open_session(channel, session_id, principal.clone())
            .await?
    };
    if resource.is_none() {
        return Ok(json_response(StatusCode::OK, session.view().await?));
    }
    if resource == Some("activity") {
        return Ok(json_response(
            StatusCode::OK,
            session
                .activity(query.get("conversationId").map(String::as_str))
                .await?,
        ));
    }
    if resource == Some("events") {
        return sse_activity_response(
            state,
            session,
            headers,
            principal,
            query.get("conversationId").cloned(),
        )
        .await;
    }
    if resource == Some("usage") {
        return Ok(json_response(
            StatusCode::OK,
            session
                .usage(crate::UsageOptions {
                    request_id: query.get("requestId").cloned(),
                    investigation_ref: query.get("investigationRef").cloned(),
                })
                .await?,
        ));
    }
    if resource == Some("context") {
        return Ok(json_response(
            StatusCode::OK,
            session
                .context(
                    query
                        .get("requestRef")
                        .map(String::as_str)
                        .unwrap_or_default(),
                )
                .await?,
        ));
    }
    if resource == Some("responses") {
        return Ok(json_response(
            StatusCode::OK,
            session.response(request_id.unwrap_or_default()).await?,
        ));
    }

    if resource == Some("configuration") {
        if method == Method::GET {
            return Ok(json_response(
                StatusCode::OK,
                session.configuration().await?,
            ));
        }
        let value = read_object(request).await?;
        require_keys(&value, &["values", "branchId"])?;
        let values = value
            .get("values")
            .cloned()
            .ok_or_else(|| Error::new("invalid-configuration", 400))?;
        let branch_id = match value.get("branchId") {
            None => None,
            Some(Value::String(id)) => Some(id.clone()),
            Some(_) => return Err(Error::new("invalid-branch-id", 400)),
        };
        return Ok(json_response(
            StatusCode::OK,
            session.configure(values, branch_id).await?,
        ));
    }

    if resource == Some("rebind") {
        let value = read_object(request)
            .await
            .map_err(|_| Error::new("invalid-rebind", 400))?;
        require_keys(&value, &["expectedHead", "implementationHash"])
            .map_err(|_| Error::new("invalid-rebind", 400))?;
        let options: RebindOptions = serde_json::from_value(Value::Object(value))
            .map_err(|_| Error::new("invalid-rebind", 400))?;
        return Ok(json_response(
            StatusCode::OK,
            session.rebind(options).await?,
        ));
    }

    if resource == Some("cancellations") {
        let value = read_object(request).await?;
        require_keys(&value, &["turnId", "branchId"])?;
        let turn = match value.get("turnId") {
            None => None,
            Some(Value::String(turn)) => Some(turn.as_str()),
            Some(_) => return Err(Error::new("invalid-turn-id", 400)),
        };
        return Ok(json_response(
            StatusCode::OK,
            session
                .abort(CancelOptions {
                    turn_id: turn.map(String::from),
                    branch_id: value
                        .get("branchId")
                        .and_then(Value::as_str)
                        .map(String::from),
                })
                .await?,
        ));
    }

    let limit = query
        .get("limit")
        .map(|v| query_usize(v))
        .unwrap_or(DEFAULT_LIMIT);
    let cursor = query.get("cursor").map(String::as_str);
    if resource == Some("safe-points") {
        let value = session
            .safe_points(SafePointsOptions {
                branch_id: query.get("branchId").cloned(),
                limit,
                cursor: cursor.map(String::from),
            })
            .await?;
        return Ok(json_response(StatusCode::OK, value));
    }
    if resource == Some("rewinds") {
        let value = read_object(request).await?;
        require_keys(&value, &["operationId", "pointId", "expectedHead"])?;
        let options: RewindOptions = serde_json::from_value(Value::Object(value))
            .map_err(|_| Error::new("invalid-input", 400))?;
        let mut value = session.rewind(options).await?;
        let created = value["created"] == true;
        value.as_object_mut().unwrap().remove("created");
        return Ok(json_response(
            if created {
                StatusCode::CREATED
            } else {
                StatusCode::OK
            },
            value,
        ));
    }
    if resource == Some("messages") {
        let until = query.get("untilCommit").map(|v| query_u64(v));
        let value = session
            .messages(HistoryOptions {
                branch_id: query.get("branchId").cloned(),
                head: query.get("head").cloned(),
                until_commit: until,
                limit,
                cursor: cursor.map(String::from),
            })
            .await
            .map_err(|error| {
                if error.code == "unsupported-capability" {
                    Error::new("not-found", 404)
                } else {
                    error
                }
            })?;
        return Ok(json_response(StatusCode::OK, value));
    }
    if method == Method::POST {
        let value = read_object(request).await?;
        require_keys(
            &value,
            &["requestId", "content", "mode", "branchId", "continuation"],
        )?;
        let request_id = value
            .get("requestId")
            .and_then(Value::as_str)
            .ok_or_else(|| Error::new("invalid-input", 400))?;
        let continuation = match value.get("continuation") {
            None => false,
            Some(Value::Bool(true)) => true,
            _ => return Err(Error::new("invalid-input", 400)),
        };
        if continuation && (value.contains_key("content") || value.contains_key("mode")) {
            return Err(Error::new("invalid-input", 400));
        }
        let content = if continuation {
            Value::Null
        } else {
            value
                .get("content")
                .cloned()
                .ok_or_else(|| Error::new("invalid-input", 400))?
        };
        let branch_id = match value.get("branchId") {
            Some(Value::String(id)) => Some(id.clone()),
            None => None,
            _ => return Err(Error::new("invalid-input", 400)),
        };
        let mode = match value.get("mode") {
            None => None,
            Some(Value::String(mode)) => Some(mode.as_str()),
            Some(_) => return Err(Error::new("invalid-input-mode", 400)),
        };
        let receipt = session
            .submit(
                request_id,
                content,
                InputOptions {
                    branch_id,
                    mode: mode.map(String::from),
                    continuation,
                },
            )
            .await?;
        require_same_identity(&state, headers, &principal).await?;
        session.find_input(&receipt.request_id).await?;
        let status = if receipt.created {
            StatusCode::ACCEPTED
        } else {
            StatusCode::OK
        };
        let mut response = json_response(status, receipt.input);
        if receipt.created {
            let location = format!(
                "{}/{}",
                url.path(),
                encode_path_component(&receipt.request_id)
            );
            response.headers_mut().insert(
                header::LOCATION,
                HeaderValue::from_str(&location).map_err(|_| Error::new("invalid-request", 400))?,
            );
        }
        return Ok(response);
    }

    if request_id.is_none() {
        return Ok(json_response(
            StatusCode::OK,
            session.list_inputs(limit, cursor).await?,
        ));
    }
    let request_id = request_id.unwrap();
    if events.is_none() {
        let input = session
            .find_input(request_id)
            .await?
            .ok_or_else(|| Error::new("input-not-found", 404))?;
        return Ok(json_response(StatusCode::OK, input));
    }
    sse_response(state, session, headers, principal, request_id.to_owned()).await
}

async fn sse_activity_response(
    state: AppState,
    session: Session,
    headers: HeaderMap,
    principal: Value,
    conversation_id: Option<String>,
) -> Result<Response> {
    let mut events = session.watch_activity(conversation_id.as_deref()).await?;
    let first = events
        .next()
        .await
        .transpose()?
        .ok_or_else(|| Error::new("observation-ended", 503))?;
    authorize_activity_event(
        &state,
        &session,
        &headers,
        &principal,
        conversation_id.as_deref(),
    )
    .await?;
    let first = encode_event(&first)?;
    let mut ticks = interval_at(
        Instant::now() + Duration::from_secs(15),
        Duration::from_secs(15),
    );
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let stream: Pin<Box<dyn futures_util::Stream<Item = Result<Bytes>> + Send>> = Box::pin(
        async_stream::try_stream! {
            yield first;
            loop {
                let next = tokio::select! { event = events.next() => Some(event), _ = ticks.tick() => None };
                match next {
                    Some(None) => break,
                    Some(Some(Err(error))) => Err(error)?,
                    Some(Some(Ok(value))) => {
                        authorize_activity_event(&state,&session,&headers,&principal,conversation_id.as_deref()).await?;
                        yield encode_event(&value)?;
                    }
                    None => {
                        authorize_activity_event(&state,&session,&headers,&principal,conversation_id.as_deref()).await?;
                        yield Bytes::from_static(b": keep-alive\n\n");
                    }
                }
            }
        },
    );
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

async fn authorize_activity_event(
    state: &AppState,
    session: &Session,
    headers: &HeaderMap,
    principal: &Value,
    conversation_id: Option<&str>,
) -> Result<()> {
    require_same_identity(state, headers.clone(), principal).await?;
    session.activity(conversation_id).await?;
    Ok(())
}

async fn identity(state: &AppState, headers: HeaderMap) -> Result<Value> {
    let principal = tokio::time::timeout(
        Duration::from_secs(5),
        state.authenticate.authenticate(headers),
    )
    .await
    .map_err(|_| Error::new("timeout", 503))??
    .ok_or_else(|| Error::new("unauthenticated", 401))?;
    for key in ["namespace", "id", "scope"] {
        if !principal
            .get(key)
            .and_then(Value::as_str)
            .is_some_and(|v| !v.is_empty())
        {
            return Err(Error::new("unauthenticated", 401));
        }
    }
    Ok(principal)
}

async fn require_same_identity(
    state: &AppState,
    headers: HeaderMap,
    expected: &Value,
) -> Result<()> {
    let actual = identity(state, headers).await?;
    if ["namespace", "id", "scope"]
        .iter()
        .any(|key| actual.get(*key) != expected.get(*key))
    {
        return Err(Error::new("forbidden", 403));
    }
    Ok(())
}

async fn sse_response(
    state: AppState,
    session: Session,
    headers: HeaderMap,
    principal: Value,
    request_id: String,
) -> Result<Response> {
    let mut events = session.watch(&request_id).await?;
    let first = events
        .next()
        .await
        .transpose()?
        .ok_or_else(|| Error::new("observation-ended", 503))?;
    authorize_event(&state, &session, &headers, &principal, &request_id).await?;
    let first = encode_event(&first)?;
    let mut ticks = interval_at(
        Instant::now() + Duration::from_secs(15),
        Duration::from_secs(15),
    );
    ticks.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let stream: Pin<Box<dyn futures_util::Stream<Item = Result<Bytes>> + Send>> =
        Box::pin(async_stream::try_stream! {
            yield first;
            loop {
                let next = tokio::select! {
                    event = events.next() => Some(event),
                    _ = ticks.tick() => None,
                };
                match next {
                    Some(None) => break,
                    Some(Some(Err(error))) => Err(error)?,
                    Some(Some(Ok(value))) => {
                        authorize_event(&state, &session, &headers, &principal, &request_id).await?;
                        yield encode_event(&value)?;
                    }
                    None => {
                        authorize_event(&state, &session, &headers, &principal, &request_id).await?;
                        yield Bytes::from_static(b": keep-alive\n\n");
                    }
                }
            }
        });
    let mut response = Response::new(Body::from_stream(stream));
    *response.status_mut() = StatusCode::OK;
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("text/event-stream; charset=utf-8"),
    );
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
        .headers_mut()
        .insert("x-accel-buffering", HeaderValue::from_static("no"));
    Ok(response)
}

async fn authorize_event(
    state: &AppState,
    session: &Session,
    headers: &HeaderMap,
    principal: &Value,
    request_id: &str,
) -> Result<()> {
    require_same_identity(state, headers.clone(), principal).await?;
    session.find_input(request_id).await?;
    Ok(())
}

fn encode_event(event: &Value) -> Result<Bytes> {
    let kind = event
        .get("type")
        .and_then(Value::as_str)
        .ok_or_else(|| Error::new("invalid-stream", 503))?;
    let data = serde_json::to_string(event).map_err(|_| Error::new("invalid-stream", 503))?;
    Ok(Bytes::from(format!("event: {kind}\ndata: {data}\n\n")))
}

async fn read_object(request: Request<Body>) -> Result<Map<String, Value>> {
    let content_type = request
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");
    let media_type = content_type.split(';').next().unwrap_or("");
    if !media_type.eq_ignore_ascii_case("application/json") {
        return Err(Error::new("json-required", 415));
    }
    let bytes = to_bytes(request.into_body(), MAX_BODY + 1)
        .await
        .map_err(|_| Error::new("body-too-large", 413))?;
    if bytes.len() > MAX_BODY {
        return Err(Error::new("body-too-large", 413));
    }
    let value: Value =
        serde_json::from_slice(&bytes).map_err(|_| Error::new("invalid-json", 400))?;
    value
        .as_object()
        .cloned()
        .ok_or_else(|| Error::new("invalid-json", 400))
}

fn require_keys(value: &Map<String, Value>, allowed: &[&str]) -> Result<()> {
    if value.keys().any(|key| !allowed.contains(&key.as_str())) {
        return Err(Error::new("invalid-input", 400));
    }
    Ok(())
}

fn json_response(status: StatusCode, value: Value) -> Response {
    let mut response = (status, axum::Json(value)).into_response();
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response.headers_mut().insert(
        header::CONTENT_TYPE,
        HeaderValue::from_static("application/json; charset=utf-8"),
    );
    response
}

fn error_response(error: Error) -> Response {
    let code = error.code;
    let mut body = json!({"error":{"code":code.clone(),"message":code}});
    if let Some(details) = error.details {
        body["error"]["details"] = details;
    }
    json_response(
        StatusCode::from_u16(error.status).unwrap_or(StatusCode::INTERNAL_SERVER_ERROR),
        body,
    )
}

fn decode_path(path: &str) -> Result<Vec<String>> {
    path.split('/')
        .filter(|part| !part.is_empty())
        .map(decode_component)
        .collect()
}

fn decode_component(part: &str) -> Result<String> {
    let bytes = part.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(Error::new("invalid-request", 400));
            }
            let hi = hex(bytes[i + 1]).ok_or_else(|| Error::new("invalid-request", 400))?;
            let lo = hex(bytes[i + 2]).ok_or_else(|| Error::new("invalid-request", 400))?;
            decoded.push((hi << 4) | lo);
            i += 3;
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(decoded).map_err(|_| Error::new("invalid-request", 400))
}

fn hex(value: u8) -> Option<u8> {
    match value {
        b'0'..=b'9' => Some(value - b'0'),
        b'a'..=b'f' => Some(value - b'a' + 10),
        b'A'..=b'F' => Some(value - b'A' + 10),
        _ => None,
    }
}

fn encode_path_component(value: &str) -> String {
    let mut output = String::new();
    for byte in value.bytes() {
        if byte.is_ascii_alphanumeric() || b"-_.~".contains(&byte) {
            output.push(byte as char);
        } else {
            output.push_str(&format!("%{byte:02X}"));
        }
    }
    output
}

fn parse_query(query: &str) -> std::collections::HashMap<String, String> {
    let mut result = std::collections::HashMap::new();
    for pair in query.split('&') {
        let (key, value) = pair.split_once('=').unwrap_or((pair, ""));
        result
            .entry(decode_form_component(key))
            .or_insert_with(|| decode_form_component(value));
    }
    result
}

fn decode_form_component(value: &str) -> String {
    let bytes = value.as_bytes();
    let mut decoded = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'+' {
            decoded.push(b' ');
            i += 1;
        } else if bytes[i] == b'%' && i + 2 < bytes.len() {
            if let (Some(hi), Some(lo)) = (hex(bytes[i + 1]), hex(bytes[i + 2])) {
                decoded.push((hi << 4) | lo);
                i += 3;
            } else {
                decoded.push(bytes[i]);
                i += 1;
            }
        } else {
            decoded.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8_lossy(&decoded).into_owned()
}

fn query_number(value: &str) -> Option<f64> {
    let trimmed = value.trim();
    if trimmed.is_empty() {
        Some(0.0)
    } else {
        trimmed.parse::<f64>().ok()
    }
}

fn query_usize(value: &str) -> usize {
    query_number(value)
        .filter(|n| n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n <= usize::MAX as f64)
        .map(|n| n as usize)
        .unwrap_or(0)
}

fn query_u64(value: &str) -> u64 {
    query_number(value)
        .filter(|n| n.is_finite() && *n >= 0.0 && n.fract() == 0.0 && *n <= 9_007_199_254_740_991.0)
        .map(|n| n as u64)
        .unwrap_or(0)
}

#[cfg(test)]
mod error_tests {
    use super::*;

    #[tokio::test]
    async fn http_error_details_are_optional_structured_fields() {
        let plain = error_response(Error::new("forbidden", 403));
        let plain = to_bytes(plain.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&plain).unwrap(),
            json!({"error":{"code":"forbidden","message":"forbidden"}})
        );

        let details = json!({"constraint":"material-read","conversationId":"conversation-a"});
        let detailed =
            error_response(Error::new("conversation-forbidden", 403).with_details(details.clone()));
        let detailed = to_bytes(detailed.into_body(), usize::MAX).await.unwrap();
        assert_eq!(
            serde_json::from_slice::<Value>(&detailed).unwrap(),
            json!({"error":{"code":"conversation-forbidden","message":"conversation-forbidden","details":details}})
        );
    }
}
