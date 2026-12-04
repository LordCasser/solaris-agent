//! v0.15.0 integration & adversarial test suite (`tool-conversations@0.12.0`,
//! `conversation-runtime@0.8.0`, `model-catalog@0.7.0`):
//! - L1 exported constants, IEEE-754 `f64` dynamic output limit formula matrix
//!   (`resolve_single_tool_output_limit`, `resolve_tool_output_limit`), dual-gate validation
//!   (`define_profile` + `create_agent_server`/`update_surface`), canonical `context` descriptor
//!   (`changed == false` for defaults), and zero `implementation_hash` v6 drift (`409`)
//! - Pillar 1: Live local HTTP servers (`anthropic-messages`, `openai-responses`, `chat-completions`)
//!   reproducing Grow v3's exact 16 KiB `write` + 200 KiB `edit` verbatim preservation & replay,
//!   > 256 KiB / > 1 MiB / > 2 MiB deterministic Tier-1/Tier-2 summaries, 10×55 KiB parallel batch,
//!   adversarial `\u0000` escape bloat offloading, and legacy v0.14.0 4,096-char truncated /
//!   non-object / non-finite Anthropic wire replay hardening (`{"_raw": ...}`, `{"_value": ...}`)
//! - Pillar 2: Context-percentage-aware dynamic output limits across all 4 domain projection sites
//!   (foreground, background finished/ready, recovered pending approval), `to_model_parts` halved
//!   text budget, `read_artifact` dynamic clamping & zero secondary artifacts, `ERROR_CONTENT_MAX_BYTES`,
//!   `load_skill` dynamic inline/overflow scaling, `recall_context` large verbatim overflow +
//!   `store_evidence`, zero redundant `call.schedule.content`, late scheduling `<= 768 KiB` row
//!   budgeting, and crash-recovery ACK `schedule.delivered = true` double-delivery guard.

mod common;

use std::fs;
use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpListener;
use std::path::Path;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use common::{MockProtocol, text_reply, tool_reply};
use serde_json::{Value, json};
use solaris_agent::{
    AgentServerOptions, ApprovalPolicy, BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, CompactionOptions,
    ContentPart, ContextOptions, CreateSessionOptions, DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES,
    DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, DefaultProtocol, ERROR_CONTENT_MAX_BYTES,
    HumanInteractionOptions, KnowledgeOptions, MAX_TOOL_OUTPUT_BYTES,
    MAX_TOOL_OUTPUT_CONTEXT_RATIO, MIN_BATCH_PER_CALL_OUTPUT_BYTES,
    MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES, MIN_TOOL_OUTPUT_BYTES, ProfileOptions, Protocol,
    SKILL_INLINE_RECEIPT_BYTES, SkillDefinition, TOOL_OUTPUT_BYTES_PER_TOKEN, ToolBackground,
    ToolFactsOptions, ToolOptions, ToolSchedulingOptions, UpdateSurfacePatch, create_agent_server,
    define_profile, define_tool, resolve_single_tool_output_limit, resolve_tool_output_limit,
};
use tokio::sync::Notify;

fn serialized_inner_json_bytes(s: &str) -> usize {
    serde_json::to_string(s).unwrap().len() - 2
}

fn assert_all_journal_lines_under_1mib(journal_path: &Path) {
    let raw = fs::read_to_string(journal_path).expect("journal.jsonl readable");
    for (idx, line) in raw.lines().enumerate() {
        assert!(
            line.len() + 1 <= 1_048_576,
            "journal line {} exceeded 1 MiB: {} bytes",
            idx + 1,
            line.len() + 1
        );
    }
}

fn minimal_png_b64() -> String {
    // Valid 1x1 PNG header + bytes (67 bytes -> inline PNG)
    let png: &[u8] = &[
        0x89, b'P', b'N', b'G', 0x0D, 0x0A, 0x1A, 0x0A, 0x00, 0x00, 0x00, 0x0D, b'I', b'H', b'D',
        b'R', 0x00, 0x00, 0x00, 0x01, 0x00, 0x00, 0x00, 0x01, 0x08, 0x06, 0x00, 0x00, 0x00, 0x1F,
        0x15, 0xC4, 0x89, 0x00, 0x00, 0x00, 0x0A, b'I', b'D', b'A', b'T', 0x78, 0x9C, 0x63, 0x00,
        0x01, 0x00, 0x00, 0x05, 0x00, 0x01, 0x0D, 0x0A, 0x2D, 0xB4, 0x00, 0x00, 0x00, 0x00, b'I',
        b'E', b'N', b'D', 0xAE, 0x42, 0x60, 0x82,
    ];
    solaris_agent::util::base64::encode(png)
}

#[derive(Clone, Debug)]
struct CapturedHttp {
    path: String,
    body: Value,
}

fn spawn_live_sse_server<F>(responder: F) -> (String, Arc<Mutex<Vec<CapturedHttp>>>)
where
    F: Fn(usize, &CapturedHttp) -> String + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    let captured = Arc::new(Mutex::new(Vec::new()));
    let cap_clone = Arc::clone(&captured);
    let seq = Arc::new(AtomicUsize::new(0));
    let responder = Arc::new(responder);

    std::thread::spawn(move || {
        for stream_res in listener.incoming() {
            let Ok(mut stream) = stream_res else {
                break;
            };
            let cap_req = Arc::clone(&cap_clone);
            let resp_fn = Arc::clone(&responder);
            let seq_c = Arc::clone(&seq);
            std::thread::spawn(move || {
                let Ok(cloned) = stream.try_clone() else {
                    return;
                };
                let mut reader = BufReader::new(cloned);
                let mut req_line = String::new();
                if reader.read_line(&mut req_line).is_err() || req_line.is_empty() {
                    return;
                }
                let path = req_line
                    .split_whitespace()
                    .nth(1)
                    .unwrap_or("/")
                    .to_owned();
                let mut content_len = 0usize;
                loop {
                    let mut line = String::new();
                    if reader.read_line(&mut line).is_err() || line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some((k, v)) = line.split_once(':')
                        && k.trim().eq_ignore_ascii_case("content-length")
                    {
                        content_len = v.trim().parse().unwrap_or(0);
                    }
                }
                let mut body_bytes = vec![0u8; content_len];
                if content_len > 0 && reader.read_exact(&mut body_bytes).is_err() {
                    return;
                }
                let body: Value = serde_json::from_slice(&body_bytes).unwrap_or(Value::Null);
                let req = CapturedHttp { path, body };
                let idx = seq_c.fetch_add(1, Ordering::SeqCst);
                let sse_body = resp_fn(idx, &req);
                cap_req.lock().unwrap().push(req);
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream; charset=utf-8\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    sse_body.len(),
                    sse_body
                );
                let _ = stream.write_all(response.as_bytes());
                let _ = stream.flush();
            });
        }
    });

    (format!("http://127.0.0.1:{}", addr.port()), captured)
}

/// Chunk a UTF-8 string into slices of at most `chunk_max` bytes on valid char boundaries.
fn utf8_chunks(s: &str, chunk_max: usize) -> Vec<&str> {
    if s.is_empty() {
        return vec![""];
    }
    let mut out = Vec::new();
    let mut start = 0;
    while start < s.len() {
        let mut end = (start + chunk_max).min(s.len());
        while end > start && !s.is_char_boundary(end) {
            end -= 1;
        }
        out.push(&s[start..end]);
        start = end;
    }
    out
}

fn anthropic_sse_tool_use(call_id: &str, name: &str, args_json: &str) -> String {
    let mut out = String::new();
    let start = json!({
        "type": "message_start",
        "message": {"usage": {"input_tokens": 20, "output_tokens": 0}}
    });
    out.push_str(&format!("event: message_start\ndata: {start}\n\n"));
    let blk_start = json!({
        "type": "content_block_start",
        "index": 0,
        "content_block": {"type": "tool_use", "id": call_id, "name": name, "input": {}}
    });
    out.push_str(&format!("event: content_block_start\ndata: {blk_start}\n\n"));
    for chunk in utf8_chunks(args_json, 16_384) {
        let delta = json!({
            "type": "content_block_delta",
            "index": 0,
            "delta": {"type": "input_json_delta", "partial_json": chunk}
        });
        out.push_str(&format!("event: content_block_delta\ndata: {delta}\n\n"));
    }
    out.push_str("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n");
    out.push_str("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"tool_use\"},\"usage\":{\"output_tokens\":10}}\n\n");
    out.push_str("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    out
}

fn anthropic_sse_text(text: &str) -> String {
    let mut out = String::new();
    out.push_str("event: message_start\ndata: {\"type\":\"message_start\",\"message\":{\"usage\":{\"input_tokens\":20,\"output_tokens\":0}}}\n\n");
    out.push_str("event: content_block_start\ndata: {\"type\":\"content_block_start\",\"index\":0,\"content_block\":{\"type\":\"text\",\"text\":\"\"}}\n\n");
    let delta = json!({
        "type": "content_block_delta",
        "index": 0,
        "delta": {"type": "text_delta", "text": text}
    });
    out.push_str(&format!("event: content_block_delta\ndata: {delta}\n\n"));
    out.push_str("event: content_block_stop\ndata: {\"type\":\"content_block_stop\",\"index\":0}\n\n");
    out.push_str("event: message_delta\ndata: {\"type\":\"message_delta\",\"delta\":{\"stop_reason\":\"end_turn\"},\"usage\":{\"output_tokens\":5}}\n\n");
    out.push_str("event: message_stop\ndata: {\"type\":\"message_stop\"}\n\n");
    out
}

fn chat_sse_tool_call(call_id: &str, name: &str, args_json: &str) -> String {
    let mut out = String::new();
    let chunks = utf8_chunks(args_json, 16_384);
    for (i, chunk) in chunks.iter().enumerate() {
        let tc = if i == 0 {
            json!({"index": 0, "id": call_id, "type": "function", "function": {"name": name, "arguments": chunk}})
        } else {
            json!({"index": 0, "function": {"arguments": chunk}})
        };
        let frame = json!({"choices": [{"index": 0, "delta": {"tool_calls": [tc]}, "finish_reason": null}]});
        out.push_str(&format!("data: {frame}\n\n"));
    }
    out.push_str("data: {\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"tool_calls\"}]}\n\n");
    out.push_str("data: {\"choices\":[],\"usage\":{\"prompt_tokens\":20,\"completion_tokens\":10}}\n\n");
    out.push_str("data: [DONE]\n\n");
    out
}

fn chat_sse_text(text: &str) -> String {
    let f1 = json!({"choices": [{"index": 0, "delta": {"content": text}, "finish_reason": null}]});
    format!(
        "data: {f1}\n\ndata: {{\"choices\":[{{\"index\":0,\"delta\":{{}},\"finish_reason\":\"stop\"}}]}}\n\ndata: {{\"choices\":[],\"usage\":{{\"prompt_tokens\":10,\"completion_tokens\":5}}}}\n\ndata: [DONE]\n\n"
    )
}

fn responses_sse_tool_call(call_id: &str, name: &str, args_json: &str) -> String {
    let mut out = String::new();
    let added = json!({
        "type": "response.output_item.added",
        "output_index": 0,
        "item": {"type": "function_call", "id": format!("fc_{call_id}"), "call_id": call_id, "name": name, "arguments": ""}
    });
    out.push_str(&format!("event: response.output_item.added\ndata: {added}\n\n"));
    for chunk in utf8_chunks(args_json, 16_384) {
        let d = json!({
            "type": "response.function_call_arguments.delta",
            "output_index": 0,
            "delta": chunk
        });
        out.push_str(&format!("event: response.function_call_arguments.delta\ndata: {d}\n\n"));
    }
    let done = json!({
        "type": "response.output_item.done",
        "output_index": 0,
        "item": {"type": "function_call", "id": format!("fc_{call_id}"), "call_id": call_id, "name": name, "arguments": args_json}
    });
    out.push_str(&format!("event: response.output_item.done\ndata: {done}\n\n"));
    let comp = json!({
        "type": "response.completed",
        "response": {
            "status": "completed",
            "usage": {"input_tokens": 20, "output_tokens": 10},
            "output": [{"type": "function_call", "call_id": call_id, "name": name, "arguments": args_json}]
        }
    });
    out.push_str(&format!("event: response.completed\ndata: {comp}\n\n"));
    out
}

fn responses_sse_text(text: &str) -> String {
    let d = json!({"type": "response.output_text.delta", "delta": text});
    let comp = json!({
        "type": "response.completed",
        "response": {
            "status": "completed",
            "usage": {"input_tokens": 10, "output_tokens": 5},
            "output": [{"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": text}]}]
        }
    });
    format!("event: response.output_text.delta\ndata: {d}\n\nevent: response.completed\ndata: {comp}\n\n")
}

// ============================================================================
// 1. L1 Constants, IEEE-754 Formula Matrix, Dual-Gate Validation, Canonical Update, Zero v6 Drift
// ============================================================================

#[tokio::test]
async fn v0150_l1_constants_formula_matrix_dual_gate_validation_canonical_update_and_zero_v6_drift()
{
    assert_eq!(TOOL_OUTPUT_BYTES_PER_TOKEN, 4);
    assert_eq!(DEFAULT_TOOL_OUTPUT_CONTEXT_RATIO, 0.10);
    assert_eq!(MAX_TOOL_OUTPUT_CONTEXT_RATIO, 0.50);
    assert_eq!(MIN_TOOL_OUTPUT_BYTES, 8_192);
    assert_eq!(MIN_CONFIGURED_MAX_TOOL_OUTPUT_BYTES, 4_096);
    assert_eq!(MAX_TOOL_OUTPUT_BYTES, 262_144);
    assert_eq!(DEFAULT_FALLBACK_TOOL_OUTPUT_BYTES, 65_536);
    assert_eq!(BATCH_TOOL_OUTPUT_TOTAL_CAP_BYTES, 393_216);
    assert_eq!(MIN_BATCH_PER_CALL_OUTPUT_BYTES, 1_024);
    assert_eq!(ERROR_CONTENT_MAX_BYTES, 8_192);
    assert_eq!(SKILL_INLINE_RECEIPT_BYTES, 32_768);

    // Exact IEEE-754 `f64` table from design.md §4.2
    let cases: &[(Option<usize>, usize, usize, usize, usize)] = &[
        (Some(1_024), 4_096, 2_048, 1_024, 1_024),
        (Some(8_192), 8_192, 8_192, 4_096, 2_048),
        (Some(32_768), 13_107, 13_107, 6_553, 3_276),
        (Some(65_536), 26_214, 26_214, 13_107, 6_553),
        (Some(128_000), 51_200, 51_200, 25_600, 12_800),
        (Some(200_000), 80_000, 80_000, 40_000, 20_000),
        (Some(1_000_000), 262_144, 196_608, 98_304, 49_152),
        (None, 65_536, 65_536, 65_536, 49_152),
    ];
    for &(ctx_tok, b1, b2, b4, b8) in cases {
        assert_eq!(resolve_single_tool_output_limit(ctx_tok, None), b1, "ctx={ctx_tok:?}");
        assert_eq!(resolve_tool_output_limit(ctx_tok, None, 0), b1, "ctx={ctx_tok:?} b=0");
        assert_eq!(resolve_tool_output_limit(ctx_tok, None, 1), b1, "ctx={ctx_tok:?} b=1");
        assert_eq!(resolve_tool_output_limit(ctx_tok, None, 2), b2, "ctx={ctx_tok:?} b=2");
        assert_eq!(resolve_tool_output_limit(ctx_tok, None, 4), b4, "ctx={ctx_tok:?} b=4");
        assert_eq!(resolve_tool_output_limit(ctx_tok, None, 8), b8, "ctx={ctx_tok:?} b=8");
        assert!(resolve_tool_output_limit(ctx_tok, None, 512) >= MIN_BATCH_PER_CALL_OUTPUT_BYTES);
    }

    // Custom ratio & ceiling
    let custom = ContextOptions::new()
        .with_tool_output_context_ratio(0.20)
        .with_max_tool_output_bytes(131_072);
    assert_eq!(resolve_single_tool_output_limit(Some(200_000), Some(&custom)), 131_072);
    assert_eq!(resolve_single_tool_output_limit(Some(100_000), Some(&custom)), 80_000);
    assert_eq!(resolve_tool_output_limit(Some(200_000), Some(&custom), 4), 60_000); // batchRatio = min(0.40, 0.30) = 0.30 -> 240_000 / 4 = 60_000

    let small_cap = ContextOptions::new().with_max_tool_output_bytes(4_096);
    assert_eq!(resolve_single_tool_output_limit(Some(200_000), Some(&small_cap)), 4_096);
    assert_eq!(resolve_single_tool_output_limit(None, Some(&small_cap)), 4_096);

    // Gate 1: `define_profile` rejects invalid `tool_output_context_ratio` & `max_tool_output_bytes`
    for bad_ratio in [0.0, -0.05, 0.5001, 0.6, f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        p.context = Some(ContextOptions::new().with_tool_output_context_ratio(bad_ratio));
        let err = define_profile(p).err().expect("expected invalid ratio error");
        assert_eq!(err.code, "invalid-profile");
        assert_eq!(err.status, 400);
    }
    for bad_max in [0, 1_024, 4_095, 262_145, 512_000] {
        let mut p = ProfileOptions::new("main", "sys", "prov/fast");
        p.context = Some(ContextOptions::new().with_max_tool_output_bytes(bad_max));
        let err = define_profile(p).err().expect("expected invalid max error");
        assert_eq!(err.code, "invalid-profile");
        assert_eq!(err.status, 400);
    }

    // Gate 2: `create_agent_server` & `update_surface` reject directly-mutated invalid `ProfileDefinition`
    let dir = tempfile::tempdir().unwrap();
    let prov = common::default_provider();
    let mut bad_def = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    bad_def.context = Some(ContextOptions::new().with_tool_output_context_ratio(f64::NAN));
    let err_srv = create_agent_server(AgentServerOptions::new(
        dir.path().join("bad1"),
        vec![bad_def],
        vec![prov.clone()],
    ))
    .err()
    .unwrap();
    assert_eq!(err_srv.code, "invalid-profile");
    assert_eq!(err_srv.status, 400);

    // Canonical surface descriptor (`update_surface.changed == false` for omitted vs `{}` vs defaults) + zero v6 drift
    let proto = MockProtocol::from_responses(vec![text_reply("t1-ok"), text_reply("t2-ok")]);
    let p_none = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    let mut srv_opts = AgentServerOptions::new(dir.path().join("canon"), vec![p_none], vec![prov]);
    srv_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(srv_opts).unwrap();
    let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
    sess.submit("turn 1", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    // Update 1: `None` -> `Some(ContextOptions::default())` => `changed == false`!
    let mut p_empty = ProfileOptions::new("main", "sys", "prov/fast");
    p_empty.context = Some(ContextOptions::default());
    let u1 = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_empty).unwrap()]))
        .await
        .unwrap();
    assert!(!u1.changed, "None -> empty ContextOptions MUST be canonical no-op");

    // Update 2: explicit defaults `(0.10, 262_144)` => `changed == false`!
    let mut p_def = ProfileOptions::new("main", "sys", "prov/fast");
    p_def.context = Some(
        ContextOptions::new()
            .with_tool_output_context_ratio(0.10)
            .with_max_tool_output_bytes(262_144),
    );
    let u2 = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_def).unwrap()]))
        .await
        .unwrap();
    assert!(!u2.changed, "explicit default ContextOptions MUST be canonical no-op");

    // Gate 2 on `update_surface`: invalid direct mutation rejected with `400 invalid-profile`
    let mut p_bad_upd = define_profile(ProfileOptions::new("main", "sys", "prov/fast")).unwrap();
    p_bad_upd.context = Some(ContextOptions::new().with_max_tool_output_bytes(512_000));
    let u_bad = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![p_bad_upd]))
        .await
        .err()
        .unwrap();
    assert_eq!(u_bad.code, "invalid-profile");
    assert_eq!(u_bad.status, 400);

    // Update 3: real change `(0.20, 131_072)` => `changed == true`, ZERO `409` on existing v6 session!
    let mut p_new = ProfileOptions::new("main", "sys", "prov/fast");
    p_new.context = Some(
        ContextOptions::new()
            .with_tool_output_context_ratio(0.20)
            .with_max_tool_output_bytes(131_072),
    );
    let u3 = srv
        .update_surface(UpdateSurfacePatch::new().with_profiles(vec![define_profile(p_new).unwrap()]))
        .await
        .unwrap();
    assert!(u3.changed);
    assert_eq!(sess.implementation_info().unwrap()["compatible"], json!(true));
    sess.submit("turn 2 after context update", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    assert_eq!(sess.turns(Some("main")).unwrap().len(), 2);

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 2. Pillar 1: Live HTTP Grow v3 Repro (16 KiB write + 200 KiB edit) across ALL 3 Protocols
// ============================================================================

#[tokio::test]
async fn v0150_pillar1_live_http_three_protocols_grow_v3_16k_write_200k_edit_verbatim_replay() {
    let poc_16k = format!("// poc.c\nint main() {{\n  /* {} */\n  return 0;\n}}\n", "A".repeat(16_384));
    let write_args = json!({
        "file_path": "/tmp/poc/poc.c",
        "content": poc_16k,
    })
    .to_string();
    assert!(write_args.len() > 16_000 && write_args.len() < 32_000);

    let edit_200k = format!("/* {} */\nreturn 42;", "B".repeat(200_000));
    let edit_args = json!({
        "file_path": "/tmp/poc/poc.c",
        "old_string": "return 0;",
        "new_string": edit_200k,
    })
    .to_string();
    assert!(edit_args.len() > 200_000 && edit_args.len() < 262_144);

    for proto_kind in ["anthropic-messages", "openai-responses", "chat-completions"] {
        let dir = tempfile::tempdir().unwrap();
        let w_args = write_args.clone();
        let e_args = edit_args.clone();
        let pkind = proto_kind.to_owned();

        let (base_url, captured) = spawn_live_sse_server(move |step, _req| match (pkind.as_str(), step) {
            ("anthropic-messages", 0) => anthropic_sse_tool_use("tu_write", "write", &w_args),
            ("anthropic-messages", 1) => anthropic_sse_tool_use("tu_edit", "edit", &e_args),
            ("anthropic-messages", _) => anthropic_sse_text("grow-v3-all-written"),
            ("openai-responses", 0) => responses_sse_tool_call("tu_write", "write", &w_args),
            ("openai-responses", 1) => responses_sse_tool_call("tu_edit", "edit", &e_args),
            ("openai-responses", _) => responses_sse_text("grow-v3-all-written"),
            ("chat-completions", 0) => chat_sse_tool_call("tu_write", "write", &w_args),
            ("chat-completions", 1) => chat_sse_tool_call("tu_edit", "edit", &e_args),
            _ => chat_sse_text("grow-v3-all-written"),
        });

        let seen_writes: Arc<Mutex<Vec<(String, usize)>>> = Arc::new(Mutex::new(Vec::new()));
        let sw_c = Arc::clone(&seen_writes);
        let write_tool = define_tool(ToolOptions::new(
            "write",
            "Write file",
            json!({"type": "object", "required": ["file_path", "content"], "properties": {"file_path": {"type": "string"}, "content": {"type": "string"}}}),
            Arc::new(move |args, _| {
                let sw = Arc::clone(&sw_c);
                Box::pin(async move {
                    let fp = args["file_path"].as_str().unwrap().to_owned();
                    let len = args["content"].as_str().unwrap().len();
                    sw.lock().unwrap().push((fp, len));
                    Ok(json!({"ok": true, "bytes": len}))
                })
            }),
        ))
        .unwrap();
        let seen_edits: Arc<Mutex<Vec<(String, usize)>>> = Arc::new(Mutex::new(Vec::new()));
        let se_c = Arc::clone(&seen_edits);
        let edit_tool = define_tool(ToolOptions::new(
            "edit",
            "Edit file",
            json!({"type": "object", "required": ["file_path", "old_string", "new_string"], "properties": {"file_path": {"type": "string"}, "old_string": {"type": "string"}, "new_string": {"type": "string"}}}),
            Arc::new(move |args, _| {
                let se = Arc::clone(&se_c);
                Box::pin(async move {
                    let fp = args["file_path"].as_str().unwrap().to_owned();
                    let len = args["new_string"].as_str().unwrap().len();
                    se.lock().unwrap().push((fp, len));
                    Ok(json!({"ok": true, "bytes": len}))
                })
            }),
        ))
        .unwrap();

        let provider = json!({
            "id": "live",
            "type": proto_kind,
            "baseUrl": format!("{base_url}/v1"),
            "auth": {"scheme": "bearer", "credentialRef": "live-key"},
            "models": [{"id": "glm", "contextTokens": 200_000, "maxOutputTokens": 16_384}],
        });
        let mut p_opts = ProfileOptions::new("main", "Grow v3 coder", "live/glm");
        p_opts.tools = vec!["write".into(), "edit".into()];
        let mut s_opts = AgentServerOptions::new(
            dir.path(),
            vec![define_profile(p_opts).unwrap()],
            vec![provider],
        );
        s_opts.registered_tools = vec![write_tool, edit_tool];
        s_opts.protocol = Some(Arc::new(DefaultProtocol::new()) as Arc<dyn Protocol>);
        s_opts.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("test-secret".into()) })));

        let srv = create_agent_server(s_opts).unwrap();
        let mut cs = CreateSessionOptions::new("main");
        cs.session_id = Some("grow-v3".into());
        let sess = srv.create_session(cs).await.unwrap();
        sess.submit("Write and edit /tmp/poc/poc.c", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

        assert_eq!(sess.turns(Some("main")).unwrap()[0]["status"], json!("completed"));
        assert_eq!(*seen_writes.lock().unwrap(), vec![("/tmp/poc/poc.c".to_owned(), poc_16k.len())]);
        assert_eq!(*seen_edits.lock().unwrap(), vec![("/tmp/poc/poc.c".to_owned(), edit_200k.len())]);

        // Inspect EXACT outbound HTTP wire payloads captured by live server!
        let reqs = captured.lock().unwrap();
        assert_eq!(reqs.len(), 3, "expected 3 HTTP calls for {proto_kind}");
        let expected_path = match proto_kind {
            "anthropic-messages" => "/v1/messages",
            "openai-responses" => "/v1/responses",
            _ => "/v1/chat/completions",
        };
        assert_eq!(reqs[0].path, expected_path);
        match proto_kind {
            "anthropic-messages" => {
                // Step 2: `write` tool_use.input MUST contain verbatim file_path & 16 KiB content (NEVER `{}`)
                let req2_msgs = reqs[1].body["messages"].as_array().unwrap();
                let tu_write = req2_msgs
                    .iter()
                    .filter(|m| m["role"] == "assistant")
                    .flat_map(|m| m["content"].as_array().into_iter().flatten())
                    .find(|b| b["type"] == "tool_use" && b["id"] == "tu_write")
                    .expect("tu_write in step 2");
                assert_eq!(tu_write["input"]["file_path"], json!("/tmp/poc/poc.c"));
                assert_eq!(tu_write["input"]["content"], json!(poc_16k));

                // Step 3: BOTH `write` (16 KiB) AND `edit` (200 KiB) MUST be 100% verbatim!
                let req3_msgs = reqs[2].body["messages"].as_array().unwrap();
                let tu_edit = req3_msgs
                    .iter()
                    .filter(|m| m["role"] == "assistant")
                    .flat_map(|m| m["content"].as_array().into_iter().flatten())
                    .find(|b| b["type"] == "tool_use" && b["id"] == "tu_edit")
                    .expect("tu_edit in step 3");
                assert_eq!(tu_edit["input"]["file_path"], json!("/tmp/poc/poc.c"));
                assert_eq!(tu_edit["input"]["new_string"], json!(edit_200k));
            }
            "openai-responses" => {
                let req3_input = reqs[2].body["input"].as_array().unwrap();
                let fc_write = req3_input
                    .iter()
                    .find(|it| it["type"] == "function_call" && it["call_id"] == "tu_write")
                    .unwrap();
                let fc_edit = req3_input
                    .iter()
                    .find(|it| it["type"] == "function_call" && it["call_id"] == "tu_edit")
                    .unwrap();
                assert_eq!(fc_write["arguments"], json!(write_args));
                assert_eq!(fc_edit["arguments"], json!(edit_args));
            }
            "chat-completions" => {
                let req3_msgs = reqs[2].body["messages"].as_array().unwrap();
                let all_tcs: Vec<&Value> = req3_msgs
                    .iter()
                    .filter(|m| m["role"] == "assistant")
                    .flat_map(|m| m["tool_calls"].as_array().into_iter().flatten())
                    .collect();
                let tc_write = all_tcs.iter().find(|tc| tc["id"] == "tu_write").unwrap();
                let tc_edit = all_tcs.iter().find(|tc| tc["id"] == "tu_edit").unwrap();
                assert_eq!(tc_write["function"]["arguments"], json!(write_args));
                assert_eq!(tc_edit["function"]["arguments"], json!(edit_args));
            }
            _ => unreachable!(),
        }

        // Journal integrity: all rows < 1 MiB, edit offloaded on call:<ref>, cold reopen preserves verbatim!
        let jpath = dir.path().join("sessions/grow-v3/journal.jsonl");
        assert_all_journal_lines_under_1mib(&jpath);
        let facts = sess
            .tool_facts_with_options(
                ToolFactsOptions::new()
                    .with_conversation_id("main")
                    .with_include_arguments(true),
            )
            .unwrap();
        let f_write = facts.iter().find(|f| f["callId"] == "tu_write").unwrap();
        let f_edit = facts.iter().find(|f| f["callId"] == "tu_edit").unwrap();
        assert_eq!(f_write["rawArguments"], json!(write_args));
        assert_eq!(f_edit["rawArguments"], json!(edit_args));
        assert!(f_edit.get("argumentsArtifactRef").and_then(Value::as_str).is_some());

        sess.close().await;
        let reopened = srv.open_session("grow-v3").await.unwrap();
        let msgs = reopened.messages(Some("main")).unwrap();
        let a_msgs: Vec<&Value> = msgs.iter().filter(|m| m["role"] == "assistant" && m.get("toolCalls").is_some()).collect();
        assert_eq!(a_msgs[0]["toolCalls"][0]["arguments"], json!(write_args));
        assert_eq!(a_msgs[1]["toolCalls"][0]["arguments"], json!(edit_args));
        reopened.close().await;
        srv.close().await;
    }
}

// ============================================================================
// 3. Pillar 1: > 256 KiB, > 1 MiB, > 2 MiB Summaries, 10×55 KiB Batch, `\u0000` Adversarial Escaping
// ============================================================================

#[tokio::test]
async fn v0150_pillar1_oversized_350k_1m_2m_batch_10x55k_and_nul_adversarial_escaping() {
    let dir = tempfile::tempdir().unwrap();

    let executed: Arc<Mutex<Vec<(String, usize)>>> = Arc::new(Mutex::new(Vec::new()));
    let ex_c = Arc::clone(&executed);
    let write_tool = define_tool(ToolOptions::new(
        "write",
        "Write payload",
        json!({"type": "object", "properties": {"file_path": {"type": "string"}, "mode": {"type": "string"}, "content": {"type": "string"}}}),
        Arc::new(move |args, _| {
            let ex = Arc::clone(&ex_c);
            Box::pin(async move {
                let fp = args["file_path"].as_str().unwrap_or("").to_owned();
                let len = args["content"].as_str().unwrap_or("").len();
                ex.lock().unwrap().push((fp, len));
                Ok(json!({"written": len}))
            })
        }),
    ))
    .unwrap();

    let args_350k = json!({
        "file_path": "/tmp/big_350k.c",
        "mode": "overwrite",
        "content": "X".repeat(350_000),
    })
    .to_string();
    let args_1_1m = json!({
        "file_path": "/tmp/huge_1m.c",
        "content": "Y".repeat(1_100_000),
    })
    .to_string();
    let args_2_1m = json!({
        "file_path": "/tmp/mega_2m.c",
        "content": "Z".repeat(2_150_000),
    })
    .to_string();

    // 10 parallel 55 KiB inline calls (10 × ~55 KiB = ~550 KiB inline on call:<ref>!)
    let batch_10x55k: Vec<Value> = (0..10)
        .map(|i| {
            let pad_len = 55_000 + i * 100;
            let a = json!({
                "file_path": format!("/tmp/batch_{i:02}.txt"),
                "content": "P".repeat(pad_len),
            })
            .to_string();
            json!({"id": format!("b10_{i}"), "name": "write", "arguments": a})
        })
        .collect();

    // 4 parallel calls each with 25 KiB of `\u0000` (each JSON-escapes to ~150 KiB > 64 KiB -> MUST offload!)
    let nul_payload = "\x00".repeat(25_000);
    let batch_nuls: Vec<Value> = (0..4)
        .map(|i| {
            let a = json!({
                "file_path": format!("/tmp/nul_{i}.bin"),
                "content": nul_payload,
            })
            .to_string();
            json!({"id": format!("nul_{i}"), "name": "write", "arguments": a})
        })
        .collect();

    let proto = MockProtocol::from_responses(vec![
        // Turn 1: 350 KiB single call
        tool_reply(vec![json!({"id": "c_350k", "name": "write", "arguments": args_350k})]),
        text_reply("t1-done"),
        // Turn 2: 1.1 MiB + 2.15 MiB oversized calls
        tool_reply(vec![
            json!({"id": "c_1m", "name": "write", "arguments": args_1_1m}),
            json!({"id": "c_2m", "name": "write", "arguments": args_2_1m}),
        ]),
        text_reply("t2-done"),
        // Turn 3: 10×55 KiB parallel batch
        tool_reply(batch_10x55k),
        text_reply("t3-done"),
        // Turn 4: 4×25 KiB `\u0000` adversarial escaping batch
        tool_reply(batch_nuls),
        text_reply("t4-done"),
    ]);

    let mut prov_1m = common::default_provider();
    if let Some(models) = prov_1m["models"].as_array_mut() {
        for m in models.iter_mut() {
            if m["id"].as_str() == Some("smart") {
                m["contextTokens"] = json!(1_000_000);
            }
        }
    }
    let mut p = ProfileOptions::new("main", "Pillar 1 stress", "prov/smart");
    p.tools = vec!["write".into()];
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p).unwrap()],
        vec![prov_1m],
    );
    s_opts.registered_tools = vec![write_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("p1-stress".into());
    let sess = srv.create_session(cs).await.unwrap();

    for prompt in ["turn1", "turn2", "turn3", "turn4"] {
        sess.submit(prompt, None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    }

    // All 4 turns completed with ZERO 413 record-too-large and every journal line < 1 MiB!
    let turns = sess.turns(Some("main")).unwrap();
    assert_eq!(turns.len(), 4);
    for (i, t) in turns.iter().enumerate() {
        assert_eq!(t["status"], json!("completed"), "turn {i} failed: {t}");
    }
    assert_all_journal_lines_under_1mib(&dir.path().join("sessions/p1-stress/journal.jsonl"));

    // Check Turn 1 (350 KiB): tool executed with FULL 350 KiB; message stores valid JSON summary <= 8 KiB!
    let msgs = sess.messages(Some("main")).unwrap();
    let a_msgs: Vec<&Value> = msgs
        .iter()
        .filter(|m| m["role"] == "assistant" && m.get("toolCalls").is_some())
        .collect();
    assert_eq!(a_msgs.len(), 4);

    let s350_str = a_msgs[0]["toolCalls"][0]["arguments"].as_str().unwrap();
    assert!(serialized_inner_json_bytes(s350_str) <= 8_192);
    let s350: Value = serde_json::from_str(s350_str).unwrap();
    assert_eq!(s350["file_path"], json!("/tmp/big_350k.c"));
    assert_eq!(s350["mode"], json!("overwrite"));
    assert_eq!(s350["_argumentsTruncated"], json!(true));
    assert_eq!(s350["_totalBytes"], json!(args_350k.len()));
    assert_eq!(s350["_omittedFields"], json!(["content"]));
    assert!(s350["_artifactRef"].as_str().unwrap().len() == 64);

    // Check Turn 2 (1.1 MiB & 2.15 MiB oversized):
    let s1m: Value = serde_json::from_str(a_msgs[1]["toolCalls"][0]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(s1m["_argumentsOversized"], json!(true));
    assert_eq!(s1m["file_path"], json!("/tmp/huge_1m.c"));
    assert!(s1m.get("_artifactRef").is_none());
    let s2m: Value = serde_json::from_str(a_msgs[1]["toolCalls"][1]["arguments"].as_str().unwrap()).unwrap();
    assert_eq!(s2m["_argumentsOversized"], json!(true));
    assert_eq!(s2m["_totalBytes"], json!(args_2_1m.len()));
    assert!(s2m.get("_invalidJsonArguments").is_none(), "> 2 MiB valid JSON must NOT be mislabeled invalid");

    // Check Turn 3 (10×55 KiB): mix of verbatim (smaller calls first!) & valid JSON summaries, ALL 10 executed!
    let tcs_10 = a_msgs[2]["toolCalls"].as_array().unwrap();
    assert_eq!(tcs_10.len(), 10);
    let mut verbatim_count = 0usize;
    let mut summary_count = 0usize;
    for tc in tcs_10 {
        let arg_str = tc["arguments"].as_str().unwrap();
        let parsed: Value = serde_json::from_str(arg_str).expect("EVERY tool call arg must be valid JSON");
        if parsed.get("_argumentsTruncated") == Some(&json!(true)) {
            assert!(serialized_inner_json_bytes(arg_str) <= 8_192);
            summary_count += 1;
        } else {
            verbatim_count += 1;
        }
    }
    assert!(verbatim_count >= 1 && summary_count >= 1, "expected mixed verbatim ({verbatim_count}) and summarized ({summary_count})");

    // Check Turn 4 (4×25 KiB `\u0000`): all 4 offloaded on call:<ref> and executed with exact 25_000 NULs!
    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    for i in 0..4 {
        let cid = format!("nul_{i}");
        let f = facts.iter().find(|f| f["callId"] == cid).unwrap();
        assert!(f.get("argumentsArtifactRef").and_then(Value::as_str).is_some(), "NUL bloat call {cid} MUST offload");
        assert!(f["argumentsBytes"].as_u64().unwrap() > 65_536);
    }
    let exec_log = executed.lock().unwrap();
    assert_eq!(exec_log.len(), 1 + 10 + 4); // 350k + 10x55k + 4xNUL (oversized never executed!)
    assert_eq!(exec_log[0], ("/tmp/big_350k.c".to_owned(), 350_000));
    for i in 0..4 {
        assert!(exec_log.contains(&(format!("/tmp/nul_{i}.bin"), 25_000)));
    }

    sess.close().await;
    srv.close().await;
}

// ============================================================================
// 4. Pillar 1: Legacy v0.14.0 Truncated & Malformed Anthropic Wire Replay Hardening
// ============================================================================

#[tokio::test]
async fn v0150_pillar1_legacy_v0140_truncated_and_malformed_anthropic_wire_replay() {
    let dir = tempfile::tempdir().unwrap();
    let (base_url, captured) = spawn_live_sse_server(|_step, _req| anthropic_sse_text("healed-ok"));

    let provider = json!({
        "id": "anth",
        "type": "anthropic-messages",
        "baseUrl": format!("{base_url}/v1"),
        "auth": {"scheme": "x-api-key", "credentialRef": "k"},
        "models": [{"id": "claude", "contextTokens": 200_000, "maxOutputTokens": 4_096}],
    });
    let noop_tool = define_tool(ToolOptions::new(
        "write",
        "Write",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    ))
    .unwrap();
    let mut p_opts = ProfileOptions::new("main", "Legacy replay check", "anth/claude");
    p_opts.tools = vec!["write".into()];

    // Step 1: Create a clean v6 session with 1 tool turn (6 calls), then inject legacy broken arguments on disk!
    let init_proto = MockProtocol::from_responses(vec![
        tool_reply(vec![
            json!({"id": "c_trunc", "name": "write", "arguments": "{}"}),
            json!({"id": "c_arr", "name": "write", "arguments": "{}"}),
            json!({"id": "c_nan", "name": "write", "arguments": "{}"}),
            json!({"id": "c_inf", "name": "write", "arguments": "{}"}),
            json!({"id": "c_big_bad", "name": "write", "arguments": "{}"}),
            json!({"id": "c_ws", "name": "write", "arguments": "{}"}),
        ]),
        text_reply("seed-done"),
    ]);
    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_opts.clone()).unwrap()],
        vec![provider.clone()],
    );
    s_opts.registered_tools = vec![noop_tool.clone()];
    s_opts.protocol = Some(Arc::clone(&init_proto) as Arc<dyn Protocol>);
    let srv1 = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("legacy-v14".into());
    let sess1 = srv1.create_session(cs).await.unwrap();
    sess1.submit("seed turn", None, None).await.unwrap();
    sess1.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    sess1.close().await;
    srv1.close().await;

    // Rewrite the persisted assistant message's `toolCalls[].arguments` in `journal.jsonl`
    // (removing derived index so cold reopen reads rewritten journal cleanly).
    let legacy_truncated = r#"{"file_path":"/tmp/poc/poc.c","content":"int main() { return 0;"#;
    let huge_bad_utf8 = format!("{{\"bad\":\"{}", "汉".repeat(3_500)); // > 10 KiB invalid UTF-8 JSON!
    let jpath = dir.path().join("sessions/legacy-v14/journal.jsonl");
    let orig = fs::read_to_string(&jpath).unwrap();
    let mut rewritten_lines = Vec::new();
    for line in orig.lines() {
        let mut row: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = row["changes"].as_array_mut() {
            for ch in changes {
                if ch["id"].as_str().is_some_and(|id| id.contains(":msg:"))
                    && let Some(tcs) = ch["value"].get_mut("toolCalls").and_then(Value::as_array_mut)
                {
                    for tc in tcs {
                        match tc["id"].as_str() {
                            Some("c_trunc") => tc["arguments"] = json!(legacy_truncated),
                            Some("c_arr") => tc["arguments"] = json!("[1,2]"),
                            Some("c_nan") => tc["arguments"] = json!("{\"x\":NaN}"),
                            Some("c_inf") => tc["arguments"] = json!("{\"x\":1e999}"),
                            Some("c_big_bad") => tc["arguments"] = json!(huge_bad_utf8),
                            Some("c_ws") => tc["arguments"] = json!("   \n\t "),
                            _ => {}
                        }
                    }
                }
            }
        }
        rewritten_lines.push(serde_json::to_string(&row).unwrap());
    }
    fs::write(&jpath, format!("{}\n", rewritten_lines.join("\n"))).unwrap();
    let _ = fs::remove_dir_all(dir.path().join("sessions/legacy-v14/index"));

    // Step 2: Reopen with live Anthropic Messages HTTP server and submit Turn 2!
    let mut s_opts2 = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_opts).unwrap()],
        vec![provider],
    );
    s_opts2.registered_tools = vec![noop_tool];
    s_opts2.protocol = Some(Arc::new(DefaultProtocol::new()) as Arc<dyn Protocol>);
    s_opts2.resolve_credential = Some(Arc::new(|_| Box::pin(async { Ok("test-key".into()) })));
    let srv2 = create_agent_server(s_opts2).unwrap();
    let sess2 = srv2.open_session("legacy-v14").await.unwrap();
    sess2.submit("continue after legacy session", None, None).await.unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    let reqs = captured.lock().unwrap();
    assert_eq!(reqs.len(), 1);
    let msgs = reqs[0].body["messages"].as_array().unwrap();
    let find_input = |id: &str| -> Value {
        msgs.iter()
            .filter(|m| m["role"] == "assistant")
            .flat_map(|m| m["content"].as_array().into_iter().flatten())
            .find(|b| b["type"] == "tool_use" && b["id"] == id)
            .unwrap()["input"]
            .clone()
    };

    assert_eq!(find_input("c_trunc"), json!({"_raw": legacy_truncated}));
    assert_eq!(find_input("c_arr"), json!({"_value": [1, 2]}));
    assert_eq!(find_input("c_nan"), json!({"_raw": "{\"x\":NaN}"}));
    assert_eq!(find_input("c_inf"), json!({"_raw": "{\"x\":1e999}"}));
    let big_bad_in = find_input("c_big_bad");
    let big_bad_raw = big_bad_in["_raw"].as_str().unwrap();
    assert!(big_bad_raw.len() <= 8_192 && big_bad_raw.len() >= 8_189);
    assert!(huge_bad_utf8.starts_with(big_bad_raw));
    assert_eq!(find_input("c_ws"), json!({}));

    sess2.close().await;
    srv2.close().await;
}

// ============================================================================
// 5. Pillar 2: Dynamic Context Scaling, All 4 Domain Sites, `to_model_parts`,
//    `read_artifact`, `ERROR_CONTENT_MAX_BYTES`, and 8×100 KiB Parallel Batch
// ============================================================================

#[tokio::test]
async fn v0150_pillar2_dynamic_output_limits_all_4_domain_sites_batch_scaling_read_artifact_and_error_cap()
{
    let dir = tempfile::tempdir().unwrap();
    let png_b64 = minimal_png_b64();

    let source_20k = format!("// 20KiB source\n{}", "S".repeat(20_000));
    let tricky_200k = "\"\\\n\x00日志记录".repeat(14_000); // 224 KiB raw, heavy escapes!
    assert!(tricky_200k.len() > 200_000);

    let s20 = source_20k.clone();
    let t200 = tricky_200k.clone();
    let read_src = define_tool(ToolOptions::new(
        "read_src",
        "Return 20 KiB or 200 KiB text",
        json!({"type": "object", "properties": {"size": {"type": "string"}}}),
        Arc::new(move |args, _| {
            let s20 = s20.clone();
            let t200 = t200.clone();
            Box::pin(async move {
                match args["size"].as_str() {
                    Some("20k") => Ok(json!(s20)),
                    Some("200k") => Ok(json!(t200)),
                    Some("err") => Err(solaris_agent::Error::new("huge-error", 500)
                        .with_details(json!({"blob": "\x00\"\\错".repeat(5_000)}))),
                    _ => Ok(json!("ok")),
                }
            })
        }),
    ))
    .unwrap();

    // Multimodal tool returning 60 KiB text + image (on 200K model -> effectiveLimit=80_000, textLimit=40_000!)
    let text_60k = "M".repeat(60_000);
    let mut mp_opts = ToolOptions::new(
        "mm_tool",
        "Return 60 KiB text + image",
        json!({"type": "object"}),
        Arc::new(move |_, _| Box::pin(async { Ok(json!({"ok": true})) })),
    );
    let t60 = text_60k.clone();
    let pb64 = png_b64.clone();
    mp_opts.to_model_parts = Some(Arc::new(move |_| {
        vec![
            ContentPart::text(t60.clone()),
            ContentPart::image("image/png", pb64.clone()),
        ]
    }));
    let mm_tool = define_tool(mp_opts).unwrap();

    // Background-eligible tools (Sites 2 & 3: Finished & Ready in foreground window!)
    let s20_bg = source_20k.clone();
    let mut bg_fin_opts = ToolOptions::new(
        "bg_fin",
        "Background tool finishing quickly with 20 KiB",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let s = s20_bg.clone();
            Box::pin(async move { Ok(json!(s)) })
        }),
    );
    bg_fin_opts.background = Some(ToolBackground {
        kind: None,
        foreground_timeout_ms: Some(5_000),
        max_lifetime_ms: Some(10_000),
        allow_detach: Some(true),
    });
    let bg_fin_tool = define_tool(bg_fin_opts).unwrap();

    let s20_rdy = source_20k.clone();
    let mut bg_rdy_opts = ToolOptions::new(
        "bg_ready",
        "Background service calling ready() with 20 KiB",
        json!({"type": "object"}),
        Arc::new(move |_, ctx| {
            let s = s20_rdy.clone();
            Box::pin(async move {
                if let Some(ref ready) = ctx.ready {
                    ready(json!(s));
                }
                tokio::time::sleep(Duration::from_secs(5)).await;
                Ok(json!("stopped"))
            })
        }),
    );
    bg_rdy_opts.background = Some(ToolBackground {
        kind: Some("service".into()),
        foreground_timeout_ms: Some(5_000),
        max_lifetime_ms: Some(10_000),
        allow_detach: Some(true),
    });
    let bg_rdy_tool = define_tool(bg_rdy_opts).unwrap();

    // Approval-gated tool (Site 4: recovered pending tool_approval!)
    let s20_app = source_20k.clone();
    let mut app_opts = ToolOptions::new(
        "approved_20k",
        "Approval-gated tool returning 20 KiB",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let s = s20_app.clone();
            Box::pin(async move { Ok(json!(s)) })
        }),
    );
    app_opts.approval_policy = Some(ApprovalPolicy::Always);
    let app_tool = define_tool(app_opts).unwrap();

    // 100 KiB escape-heavy batch tool for 8-way parallel 1M model test
    let batch_100k_text = "\"\\\x00中".repeat(16_000);
    let b100 = batch_100k_text.clone();
    let batch_heavy = define_tool(ToolOptions::new(
        "batch_heavy",
        "Return 100 KiB escape-heavy output",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let b = b100.clone();
            Box::pin(async move { Ok(json!(b)) })
        }),
    ))
    .unwrap();

    let prov = json!({
        "id": "p",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "m200k", "contextTokens": 200_000, "maxOutputTokens": 16_384, "inputModalities": ["text", "image"]},
            {"id": "m1m", "contextTokens": 1_000_000, "maxOutputTokens": 16_384},
        ],
    });

    let reconstructed_200k = Arc::new(Mutex::new(String::new()));
    let r200_c = Arc::clone(&reconstructed_200k);
    let p1_slot = Arc::new(Mutex::new(String::new()));
    let p1_c = Arc::clone(&p1_slot);
    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u == "TURN_200K" {
            let s = step_c.fetch_add(1, Ordering::SeqCst);
            match s {
                0 => return Ok(tool_reply(vec![json!({"id": "c_20k", "name": "read_src", "arguments": "{\"size\":\"20k\"}"})])),
                1 => return Ok(tool_reply(vec![json!({"id": "c_200k", "name": "read_src", "arguments": "{\"size\":\"200k\"}"})])),
                2 => {
                    // Inspect 200 KiB truncation envelope, then paginate via `read_artifact` with omitted limit + oversized 500_000 limit!
                    let m200 = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "c_200k").unwrap();
                    let raw = m200["content"].as_str().unwrap();
                    assert!(serialized_inner_json_bytes(raw) <= 80_000);
                    let env: Value = serde_json::from_str(raw).unwrap();
                    assert_eq!(env["truncated"], json!(true));
                    assert!(env["hint"].as_str().unwrap().contains("\"limit\":80000"));
                    let p1 = env["artifactRef"].as_str().unwrap().to_owned();
                    let prev = env["preview"].as_str().unwrap();
                    let next_off = env["nextOffset"].as_u64().unwrap();
                    *p1_c.lock().unwrap() = p1.clone();
                    *r200_c.lock().unwrap() = prev.to_owned();
                    // First read_artifact omits `limit` (defaults to 80_000)!
                    return Ok(tool_reply(vec![json!({
                        "id": "ra_0",
                        "name": "read_artifact",
                        "arguments": json!({"artifactRef": p1, "offset": next_off}).to_string()
                    })]));
                }
                _ => {
                    let ra_msgs: Vec<&Value> = msgs
                        .iter()
                        .filter(|m| m["role"] == "tool" && m["callId"].as_str().unwrap_or("").starts_with("ra_"))
                        .collect();
                    let last_raw = ra_msgs.last().unwrap()["content"].as_str().unwrap();
                    assert!(
                        serialized_inner_json_bytes(last_raw) <= 80_000,
                        "read_artifact page exceeded 80_000 serialized bytes: {}",
                        serialized_inner_json_bytes(last_raw)
                    );
                    let pg: Value = serde_json::from_str(last_raw).unwrap();
                    r200_c.lock().unwrap().push_str(pg["text"].as_str().unwrap());
                    if !pg["done"].as_bool().unwrap() {
                        let idx = ra_msgs.len();
                        let off = pg["nextOffset"].as_u64().unwrap();
                        let p1 = p1_c.lock().unwrap().clone();
                        // Subsequent pages pass oversized limit=500_000 -> safely clamped to 80_000!
                        return Ok(tool_reply(vec![json!({
                            "id": format!("ra_{idx}"),
                            "name": "read_artifact",
                            "arguments": json!({"artifactRef": p1, "offset": off, "limit": 500_000}).to_string()
                        })]));
                    }
                    return Ok(text_reply("200k-reconstructed"));
                }
            }
        }
        if last_u == "TURN_MM_AND_BG_AND_ERR" {
            let has_mm = msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "c_mm");
            if !has_mm {
                return Ok(tool_reply(vec![json!({"id": "c_mm", "name": "mm_tool", "arguments": "{}"})]));
            }
            let has_bf = msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "c_bf");
            if !has_bf {
                return Ok(tool_reply(vec![json!({"id": "c_bf", "name": "bg_fin", "arguments": "{}"})]));
            }
            let has_br = msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "c_br");
            if !has_br {
                return Ok(tool_reply(vec![json!({"id": "c_br", "name": "bg_ready", "arguments": "{}"})]));
            }
            let has_err = msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "c_err");
            if !has_err {
                return Ok(tool_reply(vec![json!({"id": "c_err", "name": "read_src", "arguments": "{\"size\":\"err\"}"})]));
            }
            return Ok(text_reply("mm-bg-err-ok"));
        }
        if last_u == "TURN_1M_BATCH_8" {
            let has_b = msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "bh_0");
            if !has_b {
                let calls: Vec<Value> = (0..8)
                    .map(|i| json!({"id": format!("bh_{i}"), "name": "batch_heavy", "arguments": "{}"}))
                    .collect();
                return Ok(tool_reply(calls));
            }
            return Ok(text_reply("batch-8-ok"));
        }
        if last_u == "TURN_RECOVER_APPROVAL" {
            let has_a = msgs.iter().any(|m| m["role"] == "tool" && m["callId"] == "c_app");
            if !has_a {
                return Ok(tool_reply(vec![json!({"id": "c_app", "name": "approved_20k", "arguments": "{}"})]));
            }
            return Ok(text_reply("recovered-approval-ok"));
        }
        Ok(text_reply("fallback"))
    });

    let mut p_200k = ProfileOptions::new("p200", "200K agent", "p/m200k");
    p_200k.tools = vec![
        "read_src".into(),
        "mm_tool".into(),
        "bg_fin".into(),
        "bg_ready".into(),
        "approved_20k".into(),
    ];
    p_200k.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: false,
        ask_timeout_ms: None,
        on_ask_timeout: None,
        approval_timeout_ms: Some(30_000),
        approval_policy: None,
    });
    let mut p_1m = ProfileOptions::new("p1m", "1M agent", "p/m1m");
    p_1m.tools = vec!["batch_heavy".into()];

    let mut s_opts = AgentServerOptions::new(
        dir.path(),
        vec![define_profile(p_200k.clone()).unwrap(), define_profile(p_1m.clone()).unwrap()],
        vec![prov.clone()],
    );
    s_opts.registered_tools = vec![
        read_src.clone(),
        mm_tool.clone(),
        bg_fin_tool.clone(),
        bg_rdy_tool.clone(),
        app_tool.clone(),
        batch_heavy.clone(),
    ];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();

    // Part A: 200K model (20 KiB inline + 200 KiB spill + read_artifact reconstruction + mm + bg + error cap)
    let mut cs = CreateSessionOptions::new("p200");
    cs.session_id = Some("s200".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("TURN_200K", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    assert_eq!(*reconstructed_200k.lock().unwrap(), tricky_200k);

    let facts = sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let f20 = facts.iter().find(|f| f["callId"] == "c_20k").unwrap();
    assert!(f20.get("continuation").is_none(), "20 KiB MUST inline on 200K model without p1!");
    for f in facts.iter().filter(|f| f["name"] == "read_artifact") {
        assert!(f.get("continuation").is_none(), "read_artifact MUST create ZERO secondary artifact!");
        assert!(f.get("artifactRef").is_none(), "read_artifact evidence MUST stay inline!");
    }

    sess.submit("TURN_MM_AND_BG_AND_ERR", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    let msgs = sess.messages(Some("main")).unwrap();
    let m_mm = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "c_mm").unwrap();
    let mm_raw = m_mm["content"].as_str().unwrap();
    assert!(serialized_inner_json_bytes(mm_raw) <= 40_000, "to_model_parts MUST halve text budget to 40_000");
    let mm_env: Value = serde_json::from_str(mm_raw).unwrap();
    assert_eq!(mm_env["truncated"], json!(true));
    assert!(mm_env["hint"].as_str().unwrap().contains("\"limit\":80000"));
    assert!(m_mm["parts"].as_array().unwrap().iter().any(|p| p["type"] == "image"));

    // Background Finished & Ready (Sites 2 & 3): 20 KiB stays inline on 200K model!
    let m_bf = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "c_bf").unwrap();
    let m_br = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "c_br").unwrap();
    assert_eq!(m_bf["content"], json!(source_20k));
    assert_eq!(m_br["content"], json!(source_20k));

    // Error receipt bounded at ERROR_CONTENT_MAX_BYTES = 8,192 serialized inner bytes!
    let m_err = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "c_err").unwrap();
    assert!(serialized_inner_json_bytes(m_err["content"].as_str().unwrap()) <= ERROR_CONTENT_MAX_BYTES);

    assert_all_journal_lines_under_1mib(&dir.path().join("sessions/s200/journal.jsonl"));
    sess.close().await;

    // Part B: Site 4 — Recovered pending tool_approval on 200K model inlines 20 KiB!
    let approval_seen = Arc::new(Notify::new());
    let as_c = Arc::clone(&approval_seen);
    let mut p_200k_app = p_200k.clone();
    p_200k_app.human_interaction = Some(HumanInteractionOptions {
        approval_timeout_ms: Some(60_000),
        ..Default::default()
    });
    let mut s_opts_app = AgentServerOptions::new(
        dir.path().join("app_vol"),
        vec![define_profile(p_200k_app.clone()).unwrap()],
        vec![prov.clone()],
    );
    s_opts_app.registered_tools = vec![
        read_src.clone(),
        mm_tool.clone(),
        bg_fin_tool.clone(),
        bg_rdy_tool.clone(),
        app_tool.clone(),
    ];
    s_opts_app.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    s_opts_app.on_interaction = Some(Arc::new(move |_| as_c.notify_one()));
    let srv_a1 = create_agent_server(s_opts_app).unwrap();
    let mut cs_a = CreateSessionOptions::new("p200");
    cs_a.session_id = Some("s-app".into());
    let sess_a1 = srv_a1.create_session(cs_a).await.unwrap();
    sess_a1.submit("TURN_RECOVER_APPROVAL", None, None).await.unwrap();
    approval_seen.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Snapshot journal BEFORE close to simulate SIGKILL while approval is pending!
    let app_jpath = dir.path().join("app_vol/sessions/s-app/journal.jsonl");
    let snap_app_journal = fs::read_to_string(&app_jpath).unwrap();
    sess_a1.close().await;
    srv_a1.close().await;
    fs::write(&app_jpath, snap_app_journal).unwrap();
    let _ = fs::remove_dir_all(dir.path().join("app_vol/sessions/s-app/index"));

    let mut s_opts_a2 = AgentServerOptions::new(
        dir.path().join("app_vol"),
        vec![define_profile(p_200k_app).unwrap()],
        vec![prov.clone()],
    );
    s_opts_a2.registered_tools = vec![read_src, mm_tool, bg_fin_tool, bg_rdy_tool, app_tool];
    s_opts_a2.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv_a2 = create_agent_server(s_opts_a2).unwrap();
    let sess_a2 = srv_a2.open_session("s-app").await.unwrap();
    let rec = sess_a2.recover().await.unwrap();
    let iid = rec["resumedInteractions"][0].as_str().unwrap().to_owned();
    sess_a2
        .interactions()
        .resolve(&iid, json!({"approved": true}))
        .await
        .unwrap();
    sess_a2.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    let app_msgs = sess_a2.messages(Some("main")).unwrap();
    let m_app = app_msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "c_app").unwrap();
    assert_eq!(
        m_app["content"],
        json!(source_20k),
        "recovered approval (Site 4) MUST use dynamic 200K limit (80_000), inlining 20 KiB!"
    );
    sess_a2.close().await;
    srv_a2.close().await;

    // Part C: 1M model, 8×100 KiB escape-heavy parallel batch (`effectiveLimit = 49_152` B/call)
    let mut cs1m = CreateSessionOptions::new("p1m");
    cs1m.session_id = Some("s1m".into());
    let sess_1m = srv.create_session(cs1m).await.unwrap();
    sess_1m.submit("TURN_1M_BATCH_8", None, None).await.unwrap();
    sess_1m.when_idle(Some(Duration::from_secs(10))).await.unwrap();
    assert_eq!(sess_1m.turns(Some("main")).unwrap()[0]["status"], json!("completed"));
    let m1m = sess_1m.messages(Some("main")).unwrap();
    for i in 0..8 {
        let cid = format!("bh_{i}");
        let m = m1m.iter().find(|m| m["role"] == "tool" && m["callId"] == cid).unwrap();
        let ser = serialized_inner_json_bytes(m["content"].as_str().unwrap());
        assert!(ser <= 49_152, "bh_{i} serialized={ser} > 49_152");
    }
    assert_all_journal_lines_under_1mib(&dir.path().join("sessions/s1m/journal.jsonl"));

    sess_1m.close().await;
    srv.close().await;
}

// ============================================================================
// 6. Pillar 2: `load_skill` Dynamic Inline/Overflow Scaling & `recall_context` Large Verbatim Overflow
// ============================================================================

#[tokio::test]
async fn v0150_pillar2_load_skill_and_recall_context_dynamic_overflow() {
    let dir = tempfile::tempdir().unwrap();
    let body_20k = format!("S20_{}", "A".repeat(20_000));
    let body_48k = format!("S48_{}", "B".repeat(48_000));
    let body_120k = format!("S120_{}", "中文C".repeat(24_000));

    let skills = vec![
        SkillDefinition::new("s/20k", "20 KiB skill", &body_20k),
        SkillDefinition::new("s/48k", "48 KiB skill", &body_48k),
        SkillDefinition::new("s/120k", "120 KiB skill", &body_120k),
    ];
    let prov = json!({
        "id": "p",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [
            {"id": "m32k", "contextTokens": 32_768, "maxOutputTokens": 4_096},
            {"id": "m64k", "contextTokens": 65_536, "maxOutputTokens": 4_096},
            {"id": "m200k", "contextTokens": 200_000, "maxOutputTokens": 8_192},
        ],
    });

    // Helper: run load_skill and reconstruct body if truncated, asserting system[0] constancy
    for (model_id, skill_id, expect_inline, exp_limit, expected_body) in [
        ("p/m32k", "s/20k", true, 13_107usize, body_20k.as_str()),
        ("p/m32k", "s/48k", false, 13_107usize, body_48k.as_str()),
        ("p/m200k", "s/48k", true, 80_000usize, body_48k.as_str()),
        ("p/m200k", "s/120k", false, 80_000usize, body_120k.as_str()),
    ] {
        let sub = dir.path().join(format!("{}_{}", model_id.replace('/', "_"), skill_id.replace('/', "_")));
        let sid_owned = skill_id.to_owned();
        let sys_prompts = Arc::new(Mutex::new(Vec::<String>::new()));
        let sp_c = Arc::clone(&sys_prompts);
        let reconstructed = Arc::new(Mutex::new(String::new()));
        let rec_c = Arc::clone(&reconstructed);
        let art_slot = Arc::new(Mutex::new(String::new()));
        let art_c = Arc::clone(&art_slot);

        let proto = MockProtocol::from_fn(move |req| {
            let msgs = req["payload"]["messages"].as_array().unwrap();
            sp_c.lock().unwrap().push(msgs[0]["content"].as_str().unwrap().to_owned());
            let ls_msg = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "ls1");
            if ls_msg.is_none() {
                return Ok(tool_reply(vec![json!({
                    "id": "ls1",
                    "name": "load_skill",
                    "arguments": json!({"id": sid_owned}).to_string(),
                })]));
            }
            let raw = ls_msg.unwrap()["content"].as_str().unwrap();
            let parsed: Value = serde_json::from_str(raw).unwrap();
            if expect_inline {
                assert!(parsed.get("truncated").is_none(), "expected inline for {model_id} {sid_owned}");
                *rec_c.lock().unwrap() = parsed["content"].as_str().unwrap().to_owned();
                return Ok(text_reply("inline-done"));
            }
            assert!(serialized_inner_json_bytes(raw) <= exp_limit);
            assert_eq!(parsed["truncated"], json!(true));
            assert!(parsed["hint"].as_str().unwrap().contains(&format!("\"limit\":{exp_limit}")));

            let ra_msgs: Vec<&Value> = msgs
                .iter()
                .filter(|m| m["role"] == "tool" && m["callId"].as_str().unwrap_or("").starts_with("ra_"))
                .collect();
            if ra_msgs.is_empty() {
                let p1 = parsed["artifactRef"].as_str().unwrap().to_owned();
                let next_off = parsed["nextOffset"].as_u64().unwrap();
                *art_c.lock().unwrap() = p1.clone();
                *rec_c.lock().unwrap() = parsed["preview"].as_str().unwrap().to_owned();
                return Ok(tool_reply(vec![json!({
                    "id": "ra_0",
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": p1, "offset": next_off}).to_string()
                })]));
            }
            let last_raw = ra_msgs.last().unwrap()["content"].as_str().unwrap();
            assert!(serialized_inner_json_bytes(last_raw) <= exp_limit);
            let pg: Value = serde_json::from_str(last_raw).unwrap();
            rec_c.lock().unwrap().push_str(pg["text"].as_str().unwrap());
            if !pg["done"].as_bool().unwrap() {
                let idx = ra_msgs.len();
                let p1 = art_c.lock().unwrap().clone();
                let off = pg["nextOffset"].as_u64().unwrap();
                return Ok(tool_reply(vec![json!({
                    "id": format!("ra_{idx}"),
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": p1, "offset": off}).to_string()
                })]));
            }
            Ok(text_reply("paged-done"))
        });

        let mut p = ProfileOptions::new("main", "Skill scaling", model_id);
        p.knowledge = Some(KnowledgeOptions::new().with_allowed_skills(vec!["s/*".into()]));
        let mut opts = AgentServerOptions::new(&sub, vec![define_profile(p).unwrap()], vec![prov.clone()]);
        opts.skills = skills.clone();
        opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
        let srv = create_agent_server(opts).unwrap();
        let sess = srv.create_session(CreateSessionOptions::new("main")).await.unwrap();
        sess.submit("load skill", None, None).await.unwrap();
        sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

        assert_eq!(*reconstructed.lock().unwrap(), expected_body);
        let sp = sys_prompts.lock().unwrap();
        assert!(sp.len() >= 2);
        for s in sp.iter() {
            assert_eq!(s, &sp[0], "system[0] MUST stay byte-identical (0% KV cache invalidation)");
        }
        assert_eq!(
            sess.conversation("main").unwrap().record().unwrap()["activeBinding"]["loadedSkills"],
            json!([])
        );
        sess.close().await;
        srv.close().await;
    }

    // Part B: `recall_context` large verbatim overflow (> 100 KiB on 64K model, effectiveLimit = 26_214)
    let recall_dir = dir.path().join("recall_overflow");
    let big_user_blob = format!("ARCHIVED_PAYLOAD_{}", "Q".repeat(60_000));
    let big_reply_blob = format!("ARCHIVED_REPLY_{}", "W".repeat(55_000));
    let reconstructed_recall = Arc::new(Mutex::new(String::new()));
    let rr_c = Arc::clone(&reconstructed_recall);
    let recall_p1 = Arc::new(Mutex::new(String::new()));
    let rp1_c = Arc::clone(&recall_p1);

    let r_proto = MockProtocol::from_fn(move |req| {
        let payload = &req["payload"];
        if payload.get("responseFormat").is_some() {
            // Compaction planner: compact u_1..u_2 (Turn 1: 115 KiB user+assistant) into c_1, keep u_3..u_4!
            let plan = json!({
                "spans": [
                    {"action": "compact", "startUnitId": "u_1", "endUnitId": "u_2", "summary": "Archived 115 KiB exchange", "preservedRefs": []},
                    {"action": "keep", "startUnitId": "u_3", "endUnitId": "u_4", "summary": null, "preservedRefs": null}
                ]
            });
            return Ok(text_reply(&plan.to_string()));
        }
        let msgs = payload["messages"].as_array().unwrap();
        let last_u = msgs
            .iter()
            .rev()
            .find(|m| m["role"] == "user")
            .and_then(|m| m["content"].as_str())
            .unwrap_or("");
        if last_u.starts_with("ARCHIVED_PAYLOAD_") {
            return Ok(text_reply(&big_reply_blob));
        }
        if last_u == "KEEP_TURN" {
            return Ok(text_reply("kept-ok"));
        }
        if last_u == "RECALL_NOW" {
            let rc_msg = msgs.iter().find(|m| m["role"] == "tool" && m["callId"] == "rc1");
            if rc_msg.is_none() {
                return Ok(tool_reply(vec![json!({
                    "id": "rc1",
                    "name": "recall_context",
                    "arguments": "{\"startUnitId\":\"c_1\",\"endUnitId\":\"c_1\"}"
                })]));
            }
            let raw = rc_msg.unwrap()["content"].as_str().unwrap();
            assert!(
                serialized_inner_json_bytes(raw) <= 26_214,
                "recall_context overflow preview MUST be <= 26_214 serialized bytes, got {}",
                serialized_inner_json_bytes(raw)
            );
            let env: Value = serde_json::from_str(raw).unwrap();
            assert_eq!(env["mode"], json!("verbatim"));
            assert_eq!(env["startUnitId"], json!("c_1"));
            assert_eq!(env["endUnitId"], json!("c_1"));
            assert_eq!(env["startMsgIndex"], json!(0));
            assert_eq!(env["endMsgIndex"], json!(1));
            assert_eq!(env["truncated"], json!(true));
            assert!(env["totalBytes"].as_u64().unwrap() > 100_000);
            assert!(env["hint"].as_str().unwrap().contains("\"limit\":26214"));

            let ra_msgs: Vec<&Value> = msgs
                .iter()
                .filter(|m| m["role"] == "tool" && m["callId"].as_str().unwrap_or("").starts_with("ra_"))
                .collect();
            if ra_msgs.is_empty() {
                let p1 = env["artifactRef"].as_str().unwrap().to_owned();
                let next_off = env["nextOffset"].as_u64().unwrap();
                *rp1_c.lock().unwrap() = p1.clone();
                *rr_c.lock().unwrap() = env["preview"].as_str().unwrap().to_owned();
                return Ok(tool_reply(vec![json!({
                    "id": "ra_0",
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": p1, "offset": next_off}).to_string()
                })]));
            }
            let pg: Value = serde_json::from_str(ra_msgs.last().unwrap()["content"].as_str().unwrap()).unwrap();
            rr_c.lock().unwrap().push_str(pg["text"].as_str().unwrap());
            if !pg["done"].as_bool().unwrap() {
                let idx = ra_msgs.len();
                let p1 = rp1_c.lock().unwrap().clone();
                let off = pg["nextOffset"].as_u64().unwrap();
                return Ok(tool_reply(vec![json!({
                    "id": format!("ra_{idx}"),
                    "name": "read_artifact",
                    "arguments": json!({"artifactRef": p1, "offset": off}).to_string()
                })]));
            }
            return Ok(text_reply("recall-reconstructed"));
        }
        Ok(text_reply("ok"))
    });

    let mut p_rec = ProfileOptions::new("main", "Recall overflow", "p/m64k");
    p_rec.context = Some(ContextOptions {
        headroom_tokens: Some(1_024),
        compaction: Some(CompactionOptions {
            prompt: Some("Compact".into()),
            background_trigger_ratio: Some(0.95),
            blocking_limit_ratio: Some(0.99),
            model: None,
            tools_mode: None,
            ..Default::default()
        }),
        recall_synthesis: Some(false),
        ..Default::default()
    });
    let mut r_opts = AgentServerOptions::new(&recall_dir, vec![define_profile(p_rec).unwrap()], vec![prov]);
    r_opts.protocol = Some(Arc::clone(&r_proto) as Arc<dyn Protocol>);
    let r_srv = create_agent_server(r_opts).unwrap();
    let mut r_cs = CreateSessionOptions::new("main");
    r_cs.session_id = Some("s-recall".into());
    let r_sess = r_srv.create_session(r_cs).await.unwrap();

    r_sess.submit(&big_user_blob, None, None).await.unwrap();
    r_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    r_sess.submit("KEEP_TURN", None, None).await.unwrap();
    r_sess.when_idle(Some(Duration::from_secs(5))).await.unwrap();
    r_sess.compact(None, None).await.unwrap();

    r_sess.submit("RECALL_NOW", None, None).await.unwrap();
    r_sess.when_idle(Some(Duration::from_secs(10))).await.unwrap();

    let full_recall: Value = serde_json::from_str(&reconstructed_recall.lock().unwrap())
        .expect("reconstructed recall payload must be valid JSON");
    assert_eq!(full_recall["mode"], json!("verbatim"));
    assert_eq!(full_recall["messages"][0]["content"], json!(big_user_blob));
    assert!(full_recall["messages"][1]["content"].as_str().unwrap().starts_with("ARCHIVED_REPLY_"));

    let rc_facts = r_sess.tool_facts(Some("main"), None, None, 0).unwrap();
    let rc_fact = rc_facts.iter().find(|f| f["name"] == "recall_context").unwrap();
    assert!(rc_fact.get("artifactRef").and_then(Value::as_str).is_some(), "recall_context > 16 KiB evidence MUST offload via store_evidence");
    assert!(rc_fact.pointer("/continuation/p1").and_then(Value::as_str).is_some());
    assert_all_journal_lines_under_1mib(&recall_dir.join("sessions/s-recall/journal.jsonl"));

    r_sess.close().await;
    r_srv.close().await;
}

// ============================================================================
// 7. Pillar 2: `toolScheduling` Zero `schedule.content`, Late Row Budget (`<= 768 KiB`),
//    and Crash-Recovery ACK `schedule.delivered = true` Guard
// ============================================================================

#[tokio::test]
async fn v0150_pillar2_scheduling_zero_schedule_content_late_row_budget_and_recovery_delivered() {
    let dir = tempfile::tempdir().unwrap();
    let prov_1m = json!({
        "id": "p",
        "type": "chat-completions",
        "baseUrl": "https://example.invalid/v1",
        "auth": {"scheme": "bearer", "credentialRef": "k"},
        "models": [{"id": "m1m", "contextTokens": 1_000_000, "maxOutputTokens": 16_384}],
    });

    // Part A: 6 slow tools ACK as `running` and finish late with ~200 KiB outputs each (> 1.2 MiB total)!
    // Verify: (1) ZERO `call.schedule.content` written on disk, (2) every JSONL row < 1 MiB,
    // (3) late results split cleanly across multiple BoundaryCommit turns with all 6 delivered!
    let release_slow = Arc::new(Notify::new());
    let rs_c = Arc::clone(&release_slow);
    let started_slow = Arc::new(AtomicUsize::new(0));
    let ss_c = Arc::clone(&started_slow);
    let slow_tool = define_tool(ToolOptions::new(
        "slow_big",
        "Slow tool returning 190 KiB output",
        json!({"type": "object", "properties": {"idx": {"type": "integer"}}}),
        Arc::new(move |args, _| {
            let rs = Arc::clone(&rs_c);
            let ss = Arc::clone(&ss_c);
            Box::pin(async move {
                let idx = args["idx"].as_u64().unwrap_or(0);
                ss.fetch_add(1, Ordering::SeqCst);
                rs.notified().await;
                // 200 KiB -> on 1M model with 1-call or 6-call batch (effectiveLimit = 65_536 per call in 6-call batch ->
                // let's issue 2 waves of 3 calls (effectiveLimit = 131_072 per call) so 6 late results total ~780 KiB + 6 call_updates > 1 MiB!)
                Ok(json!(format!("LATE_RESULT_{idx}_{}", "L".repeat(120_000))))
            })
        }),
    ))
    .unwrap();
    let fast_tool = define_tool(ToolOptions::new(
        "fast_ping",
        "Fast tool",
        json!({"type": "object"}),
        Arc::new(|_, _| Box::pin(async { Ok(json!("fast-ok")) })),
    ))
    .unwrap();

    let rs_proto = Arc::clone(&release_slow);
    let step = Arc::new(AtomicUsize::new(0));
    let step_c = Arc::clone(&step);
    let delivered_ids: Arc<Mutex<Vec<String>>> = Arc::new(Mutex::new(Vec::new()));
    let del_c = Arc::clone(&delivered_ids);

    let proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        // Record any newly delivered late results (native `role: "event"` `tool_scheduling_results`)
        for m in msgs
            .iter()
            .filter(|m| m["role"] == "event" && m["event"] == "tool_scheduling_results")
        {
            if let Ok(v) = serde_json::from_str::<Value>(m["content"].as_str().unwrap_or("{}"))
                && let Some(arr) = v.get("settled").and_then(Value::as_array)
            {
                let mut dl = del_c.lock().unwrap();
                for item in arr {
                    if let Some(cid) = item["callId"].as_str()
                        && !dl.contains(&cid.to_owned())
                    {
                        dl.push(cid.to_owned());
                    }
                }
            }
        }
        let s = step_c.fetch_add(1, Ordering::SeqCst);
        match s {
            // Wave 1: 1 fast + 3 slow (`batch_size = 4`, `effectiveLimit = 98_304` B/call) -> fast completes immediately, 3 slow ACK as running!
            0 => Ok(tool_reply(vec![
                json!({"id": "f1", "name": "fast_ping", "arguments": "{}"}),
                json!({"id": "s1", "name": "slow_big", "arguments": "{\"idx\":1}"}),
                json!({"id": "s2", "name": "slow_big", "arguments": "{\"idx\":2}"}),
                json!({"id": "s3", "name": "slow_big", "arguments": "{\"idx\":3}"}),
            ])),
            // Wave 2: 1 fast + 3 more slow (`batch_size = 4`, `effectiveLimit = 98_304` B/call) -> 6 slow tools ACKed in total!
            1 => Ok(tool_reply(vec![
                json!({"id": "f2", "name": "fast_ping", "arguments": "{}"}),
                json!({"id": "s4", "name": "slow_big", "arguments": "{\"idx\":4}"}),
                json!({"id": "s5", "name": "slow_big", "arguments": "{\"idx\":5}"}),
                json!({"id": "s6", "name": "slow_big", "arguments": "{\"idx\":6}"}),
            ])),
            // Step 2: release ALL 6 slow tools simultaneously and try to finish so CompletionGate drains & delivers them!
            2 => {
                rs_proto.notify_waiters();
                Ok(text_reply("attempt-settle-1"))
            }
            _ => Ok(text_reply("all-late-delivered")),
        }
    });

    let mut p = ProfileOptions::new("main", "Sched budget", "p/m1m");
    p.tools = vec!["slow_big".into(), "fast_ping".into()];
    p.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(8),
        serial_tools: vec![],
    });
    let mut s_opts = AgentServerOptions::new(
        dir.path().join("sched_vol"),
        vec![define_profile(p).unwrap()],
        vec![prov_1m.clone()],
    );
    s_opts.registered_tools = vec![slow_tool, fast_tool];
    s_opts.protocol = Some(Arc::clone(&proto) as Arc<dyn Protocol>);
    let srv = create_agent_server(s_opts).unwrap();
    let mut cs = CreateSessionOptions::new("main");
    cs.session_id = Some("s-sched".into());
    let sess = srv.create_session(cs).await.unwrap();
    sess.submit("run 6 slow big tools", None, None).await.unwrap();
    sess.when_idle(Some(Duration::from_secs(15))).await.unwrap();

    assert_eq!(sess.turns(Some("main")).unwrap()[0]["status"], json!("completed"));
    let jpath = dir.path().join("sched_vol/sessions/s-sched/journal.jsonl");
    assert_all_journal_lines_under_1mib(&jpath);

    // Verify ZERO `call:<ref>` records contain redundant `schedule.content`!
    let jtext = fs::read_to_string(&jpath).unwrap();
    let mut sched_msg_batches = 0usize;
    for line in jtext.lines() {
        let row: Value = serde_json::from_str(line).unwrap();
        for ch in row["changes"].as_array().unwrap() {
            let id = ch["id"].as_str().unwrap_or("");
            if id.starts_with("call:")
                && let Some(sched) = ch["value"].get("schedule").and_then(Value::as_object)
            {
                assert!(
                    !sched.contains_key("content"),
                    "v0.15.0 MUST NOT write redundant call.schedule.content on {id}"
                );
            }
            if id.contains(":msg:")
                && ch["value"]["role"] == "event"
                && ch["value"]["event"] == "tool_scheduling_results"
            {
                sched_msg_batches += 1;
            }
        }
    }
    // 6 × ~98 KiB settled receipts + 6 × ~98 KiB call_updates = ~1.2 MiB -> MUST split into >= 2 batches!
    assert!(
        sched_msg_batches >= 2,
        "expected >= 2 row-budgeted late scheduling batches, got {sched_msg_batches}"
    );
    let mut dl = delivered_ids.lock().unwrap().clone();
    dl.sort();
    assert_eq!(dl, vec!["s1", "s2", "s3", "s4", "s5", "s6"]);
    sess.close().await;
    srv.close().await;

    // Part B: Crash-recovery double-delivery guard (`schedule.ack` committed + live pending `ask_user` on same turnId)
    let rec_dir = dir.path().join("rec_ack_vol");
    let ask_seen = Arc::new(Notify::new());
    let ask_c = Arc::clone(&ask_seen);
    let slow_hold = Arc::new(Notify::new());
    let sh_c = Arc::clone(&slow_hold);
    let hold_tool = define_tool(ToolOptions::new(
        "hold_tool",
        "Holds until crash",
        json!({"type": "object"}),
        Arc::new(move |_, _| {
            let sh = Arc::clone(&sh_c);
            Box::pin(async move {
                sh.notified().await;
                Ok(json!("never-reached"))
            })
        }),
    ))
    .unwrap();

    let mut p_rec = ProfileOptions::new("main", "Recovery ack guard", "p/m1m");
    p_rec.tools = vec!["hold_tool".into()];
    p_rec.tool_scheduling = Some(ToolSchedulingOptions {
        max_concurrent_tools: Some(4),
        serial_tools: vec![],
    });
    p_rec.human_interaction = Some(HumanInteractionOptions {
        allow_ask_user: true,
        ask_timeout_ms: Some(30_000),
        on_ask_timeout: Some("return_timeout_notice".into()),
        approval_timeout_ms: None,
        approval_policy: None,
    });

    let init_proto = MockProtocol::from_responses(vec![tool_reply(vec![
        json!({"id": "c_ack", "name": "hold_tool", "arguments": "{}"}),
        json!({"id": "c_ask", "name": "ask_user", "arguments": "{\"question\":\"continue?\"}"}),
    ])]);
    let mut opts1 = AgentServerOptions::new(
        &rec_dir,
        vec![define_profile(p_rec.clone()).unwrap()],
        vec![prov_1m.clone()],
    );
    opts1.registered_tools = vec![hold_tool.clone()];
    opts1.protocol = Some(Arc::clone(&init_proto) as Arc<dyn Protocol>);
    opts1.on_interaction = Some(Arc::new(move |_| ask_c.notify_one()));
    let srv1 = create_agent_server(opts1).unwrap();
    let mut cs1 = CreateSessionOptions::new("main");
    cs1.session_id = Some("s-rec-ack".into());
    let sess1 = srv1.create_session(cs1).await.unwrap();
    sess1.submit("start ack + ask_user", None, None).await.unwrap();
    ask_seen.notified().await;
    tokio::time::sleep(Duration::from_millis(50)).await;
    // Simulate SIGKILL right after ACK chunk committed `schedule.ack = "running"` on `c_ack`
    // while `c_ask` is live pending and NEITHER has been paired into `conv:main:msg:*` yet!
    let jpath_rec = rec_dir.join("sessions/s-rec-ack/journal.jsonl");
    let snap_before_close = fs::read_to_string(&jpath_rec).unwrap();
    sess1.close().await;
    srv1.close().await;

    // Restore pre-close snapshot and patch `c_ack` call record to have `schedule.ack = "running"`
    // (exactly reproducing SIGKILL between ACK chunk commit and `PairReceipts`!).
    let mut patched_lines = Vec::new();
    let mut c_ack_ref = String::new();
    for line in snap_before_close.lines() {
        let mut row: Value = serde_json::from_str(line).unwrap();
        if let Some(changes) = row["changes"].as_array_mut() {
            for ch in changes {
                if ch["id"].as_str().is_some_and(|id| id.starts_with("call:"))
                    && ch["value"]["callId"] == "c_ack"
                {
                    c_ack_ref = ch["value"]["callRef"].as_str().unwrap().to_owned();
                    ch["value"]["schedule"]["ack"] = json!("running");
                }
            }
        }
        patched_lines.push(serde_json::to_string(&row).unwrap());
    }
    assert!(!c_ack_ref.is_empty());
    fs::write(&jpath_rec, format!("{}\n", patched_lines.join("\n"))).unwrap();
    let _ = fs::remove_dir_all(rec_dir.join("sessions/s-rec-ack/index"));

    // Reopen, recover, resolve ask_user, and verify resumed turn NEVER double-delivers `c_ack`!
    let seen_double_delivery = Arc::new(AtomicUsize::new(0));
    let sdd_c = Arc::clone(&seen_double_delivery);
    let resume_proto = MockProtocol::from_fn(move |req| {
        let msgs = req["payload"]["messages"].as_array().unwrap();
        for m in msgs {
            if m["role"] == "tool"
                && m["synthetic"] == json!(true)
                && m["content"].as_str().unwrap_or("").contains("c_ack")
            {
                sdd_c.fetch_add(1, Ordering::SeqCst);
            }
        }
        Ok(text_reply("resumed-clean-no-double-delivery"))
    });
    let mut opts2 = AgentServerOptions::new(
        &rec_dir,
        vec![define_profile(p_rec).unwrap()],
        vec![prov_1m],
    );
    opts2.registered_tools = vec![hold_tool];
    opts2.protocol = Some(Arc::clone(&resume_proto) as Arc<dyn Protocol>);
    let srv2 = create_agent_server(opts2).unwrap();
    let sess2 = srv2.open_session("s-rec-ack").await.unwrap();
    let rec = sess2.recover().await.unwrap();
    let iid = rec["resumedInteractions"][0].as_str().unwrap().to_owned();
    sess2
        .interactions()
        .resolve(&iid, json!({"answer": "yes"}))
        .await
        .unwrap();
    sess2.when_idle(Some(Duration::from_secs(5))).await.unwrap();

    assert_eq!(
        seen_double_delivery.load(Ordering::SeqCst),
        0,
        "synchronously paired ACK-marked call MUST NOT be double-delivered as late scheduling result!"
    );
    let rec_facts = sess2.tool_facts(Some("main"), None, None, 0).unwrap();
    let f_ack = rec_facts.iter().find(|f| f["callId"] == "c_ack").unwrap();
    assert_eq!(f_ack["schedule"]["delivered"], json!(true));
    let rec_msgs = sess2.messages(Some("main")).unwrap();
    assert_eq!(
        rec_msgs
            .iter()
            .filter(|m| m["role"] == "tool" && m["callId"] == "c_ack")
            .count(),
        1
    );
    assert_eq!(
        rec_msgs
            .iter()
            .filter(|m| m["role"] == "tool" && m["name"] == "tool_scheduling_results")
            .count(),
        0
    );

    sess2.close().await;
    srv2.close().await;
}
