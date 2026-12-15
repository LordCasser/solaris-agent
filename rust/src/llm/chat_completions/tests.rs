use super::wire_input;
use serde_json::json;

#[test]
fn assistant_history_replays_only_typed_reasoning_as_provider_reasoning_content() {
    let payload = json!({
        "activeModelKey": "ds/deepseek-reasoner",
        "activeModelBindingHash": "hash_a",
        "messages":[{
            "role":"assistant",
            "model":"ds/deepseek-reasoner",
            "modelBindingHash":"hash_a",
            "content":"answer",
            "blocks":[{"type":"text","text":"answer"},{"type":"reasoning","text":"because"}],
            "toolCalls":[{"id":"c","name":"lookup","arguments":"{}"}]
        }]
    });
    assert_eq!(
        wire_input(&payload),
        json!({"messages":[{
            "role":"assistant",
            "content":"answer",
            "tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"{}"}}],
            "reasoning_content":"because"
        }]})
    );
    // Foreign modelBindingHash on same key MUST strip reasoning_content and skip empty assistant step!
    let foreign_payload = json!({
        "activeModelKey": "ds/deepseek-reasoner",
        "activeModelBindingHash": "hash_b",
        "messages":[
            {
                "role":"assistant",
                "model":"ds/deepseek-reasoner",
                "modelBindingHash":"hash_a",
                "content":"",
                "blocks":[{"type":"reasoning","text":"only-thought"}]
            },
            {
                "role":"assistant",
                "model":"ds/deepseek-reasoner",
                "modelBindingHash":"hash_a",
                "content":"answer",
                "blocks":[{"type":"text","text":"answer"},{"type":"reasoning","text":"secret"}],
                "toolCalls":[{"id":"c","name":"lookup","arguments":"{}"}]
            }
        ]
    });
    assert_eq!(
        wire_input(&foreign_payload),
        json!({"messages":[{
            "role":"assistant",
            "content":"answer",
            "tool_calls":[{"id":"c","type":"function","function":{"name":"lookup","arguments":"{}"}}]
        }]})
    );
}

#[test]
fn ceilings_follow_the_declared_window_and_stream_byte_limit() {
    let mib = 1024 * 1024u64;
    let cases = [
        (8192u64, 1_000_000u64, None, mib, 8 * mib),
        (300_000, 1_000_000, None, 1_200_000, 9_600_000),
        (3_000_000, 3_000_000, None, 8 * mib, 64 * mib),
        (1, 1, None, mib, 8 * mib),
        (300_000, 1_000_000, Some(5_000_000u64), 1_200_000, 5_000_000),
        (8192, 1_000_000, Some(12 * mib), mib, 12 * mib),
    ];
    for (max_output, context, limit, semantic, transport) in cases {
        let mut model =
            json!({"id":"text","maxOutputTokens":max_output,"contextTokens":context});
        if let Some(limit) = limit {
            model["streamByteLimit"] = json!(limit);
        }
        let payload = json!({"model":"text","maxOutputTokens":max_output});
        assert_eq!(
            super::stream_limits(Some(&model), &payload),
            (semantic, transport),
            "maxOutput {max_output} context {context}"
        );
    }
}

#[test]
fn direct_calls_keep_a_unique_wire_match_and_reject_ambiguity() {
    let provider = json!({"models":[
        {"id":"first","wireModelId":"left","maxOutputTokens":8192,"contextTokens":1000000,"streamByteLimit":2048},
        {"id":"second","wireModelId":"right","maxOutputTokens":300000,"contextTokens":1000000,"streamByteLimit":4096}
    ]});
    let payload = json!({"model":"right","maxOutputTokens":8192});
    let entry = super::unique_wire_model(&provider, &payload)
        .unwrap()
        .unwrap();
    assert_eq!(entry["id"], "second");
    assert_eq!(super::stream_limits(Some(entry), &payload).1, 4096);

    let ambiguous = json!({"models":[
        {"id":"a","wireModelId":"shared","maxOutputTokens":8192,"contextTokens":1000000,"streamByteLimit":1024},
        {"id":"b","wireModelId":"shared","maxOutputTokens":8192,"contextTokens":1000000,"streamByteLimit":4096}
    ]});
    let error = super::unique_wire_model(&ambiguous, &json!({"model":"shared"})).unwrap_err();
    assert_eq!(error.code, "invalid-model");
    assert_eq!(error.status, 400);
}

#[cfg(test)]
mod non_sse {
    use serde_json::{Value, json};

    use std::time::Instant;

    use super::super::{NON_SSE_LIMIT, non_sse_error};
    use crate::errors::Error;

    fn classify(body: &[u8]) -> Error {
        non_sse_error(200, body, false, Instant::now(), body.len() as u64)
    }

    #[test]
    fn wire_tokens_share_the_non_2xx_status_table() {
        let cases = [
            (
                json!({"error":{"code":"context_length_exceeded"}}),
                "context-overflow",
                false,
            ),
            (
                json!({"error":{"code":"context_overflow"}}),
                "context-overflow",
                false,
            ),
            (
                json!({"error":{"type":"authentication_error"}}),
                "model-auth",
                false,
            ),
            (
                json!({"error":{"code":"invalid_api_key"}}),
                "model-auth",
                false,
            ),
            (
                json!({"error":{"type":"access_denied"}}),
                "model-auth",
                false,
            ),
            (
                json!({"error":{"code":"rate_limit_exceeded"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"type":"too_many_requests"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"code":"concurrency_exceeded"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"code":"request_concurrency_exceeded"}}),
                "rate-limit",
                true,
            ),
            (json!({"error":{"type":"server_error"}}), "transport", true),
            (
                json!({"error":{"code":"engine_overloaded"}}),
                "transport",
                true,
            ),
            // `api_error` 同时指瞬时故障与确定性失败,不能据 token 判可重试;
            // 它是独立的不可重试桶,并保留有界原样 `upstream`。
            (
                json!({"error":{"type":"api_error","message":"sk-RAW-MSG"}}),
                "model-error",
                false,
            ),
            (json!({"error":{"code":"api_error"}}), "model-error", false),
            // 类的顺序与 response_error 一致:429 桶先于 ≥500,code 先于 type。
            (
                json!({"error":{"code":"rate_limit_exceeded","type":"server_error"}}),
                "rate-limit",
                true,
            ),
            (
                json!({"error":{"code":"concurrency_limit","type":"api_error"}}),
                "rate-limit",
                true,
            ),
            // 未命中的自由文本与空对象仍落在非 SSE 的 invalid-request。
            (
                json!({"error":{"type":"invalid_request_error"}}),
                "invalid-request",
                false,
            ),
            (
                json!({"error":{"type":"weird_error"}}),
                "invalid-request",
                false,
            ),
            (
                json!({"error":{"code":"unknown_parameter"}}),
                "invalid-request",
                false,
            ),
            (json!({"error":{}}), "invalid-request", false),
        ];
        for (body, code, retryable) in cases {
            let error = classify(body.to_string().as_bytes());
            assert_eq!(error.code, code, "{body}");
            assert_eq!(error.retryable, retryable, "{body}");
            if code == "transport" {
                let td = &error.details.as_ref().expect("transport details")["transport"];
                assert_eq!(td["source"], "non-sse-error-token", "{body}");
                assert!(td.get("status").is_none(), "{body}");
                assert!(td.get("bytes").and_then(Value::as_u64).is_some(), "{body}");
                assert!(td.get("elapsedMs").and_then(Value::as_u64).is_some(), "{body}");
                assert!(error.details.as_ref().unwrap().get("upstream").is_some(), "{body}");
            } else if body["error"].as_object().unwrap().is_empty() {
                assert_eq!(error.details, None, "{body}");
            } else {
                assert!(error.details.as_ref().and_then(|d| d.get("upstream")).is_some(), "{body}");
            }
        }
    }

    #[test]
    fn embedded_status_numbers_follow_the_non_2xx_table() {
        let cases = [
            (json!({"error":{"code":401}}), "model-auth", false),
            (json!({"error":{"code":"403"}}), "model-auth", false),
            (json!({"error":{"code":429}}), "rate-limit", true),
            (json!({"error":{"code":"429"}}), "rate-limit", true),
            (json!({"error":{"code":503}}), "transport", true),
            (json!({"error":{"code":"529"}}), "transport", true),
            // 表外状态与不是状态的值按 2xx 落回 invalid-request。
            (json!({"error":{"code":400}}), "invalid-request", false),
            (json!({"error":{"code":429.5}}), "invalid-request", false),
            (json!({"error":{"code":true}}), "invalid-request", false),
            (json!({"error":{"code":"429x"}}), "invalid-request", false),
        ];
        for (body, code, retryable) in cases {
            let error = classify(body.to_string().as_bytes());
            assert_eq!(error.code, code, "{body}");
            assert_eq!(error.retryable, retryable, "{body}");
        }
    }

    #[test]
    fn other_shapes_stay_invalid_stream_with_only_a_short_wire_code() {
        let long = "z".repeat(65);
        let cases: [(Vec<u8>, Value); 7] = [
            (b"not-json".to_vec(), json!({"status":200})),
            // 值必须从第一字节开始,与 Python `raw_decode` 同口径。
            (
                br#" {"error":{"code":"rate_limit_exceeded"}}"#.to_vec(),
                json!({"status":200}),
            ),
            (
                br#"{"choices":[],"note":"sk-LEAK-BODY"}"#.to_vec(),
                json!({"status":200}),
            ),
            (
                br#"{"error":"see sk-LEAK-PROSE"}"#.to_vec(),
                json!({"status":200}),
            ),
            (
                br#"{"error":"rate_limit_exceeded"}"#.to_vec(),
                json!({"status":200,"code":"rate_limit_exceeded"}),
            ),
            (
                br#"{"code":"concurrency_exceeded","message":"sk-LEAK-FLAT"}"#.to_vec(),
                json!({"status":200,"code":"concurrency_exceeded"}),
            ),
            (
                json!({"error":long}).to_string().into_bytes(),
                json!({"status":200}),
            ),
        ];
        for (body, details) in cases {
            let error = classify(&body);
            assert_eq!(error.code, "invalid-stream", "{body:?}");
            assert!(!error.retryable, "{body:?}");
            assert_eq!(error.details, Some(details), "{body:?}");
            // 正文与 message 不进错误文本,只有状态与短 code。
            let text = format!("{error:?}");
            assert!(
                !text.contains("sk-LEAK") && !text.contains("see "),
                "{text}"
            );
        }
    }

    #[test]
    fn one_complete_value_at_the_start_is_enough() {
        let body = br#"{"error":{"code":"rate_limit_exceeded"}}MARKER-SECRET-TAIL"#;
        let error = classify(body);
        assert_eq!(error.code, "rate-limit");
        assert!(!format!("{error:?}").contains("MARKER"));
    }

    #[test]
    fn a_value_cut_by_the_bound_stays_invalid_stream() {
        let body = br#"{"error":{"code":"rate_limit_exceeded""#;
        let error = non_sse_error(200, body, true, Instant::now(), body.len() as u64);
        assert_eq!(error.code, "invalid-stream");
        assert_eq!(error.details, Some(json!({"status":200})));
    }

    #[test]
    fn a_character_split_by_the_bound_does_not_hide_the_value() {
        let mut body = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
        body.resize(NON_SSE_LIMIT - 1, b'a');
        // 「汉」占 3 字节,跨过上限:解码丢弃被切开的尾巴,开头仍是完整值。
        body.extend_from_slice("汉".as_bytes());
        body.extend_from_slice(b"tail");
        assert!(body.len() > NON_SSE_LIMIT);
        assert_eq!(
            non_sse_error(200, &body, true, Instant::now(), body.len() as u64).code,
            "rate-limit"
        );
    }

    #[test]
    fn invalid_utf8_is_not_parsed() {
        let mut split = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
        split.push(0x80);
        assert_eq!(classify(&split).code, "invalid-stream");

        let mut early = br#"{"error":{"code":"rate_limit_exceeded"}}"#.to_vec();
        early.extend_from_slice(&[0xff, 0xfe]);
        early.resize(NON_SSE_LIMIT + 8, b'a');
        let error = non_sse_error(200, &early, true, Instant::now(), early.len() as u64);
        assert_eq!(error.code, "invalid-stream");
        assert_eq!(error.details, Some(json!({"status":200})));
    }
}

#[cfg(test)]
mod stream_error_frame {
    use serde_json::{Value, json};

    use std::time::Instant;

    use super::super::stream_error;
    use crate::errors::Error;

    fn classify(error: Value) -> Error {
        stream_error(&error, Instant::now(), 0)
    }

    #[test]
    fn the_gateway_frame_is_unretryable_and_keeps_bounded_upstream() {
        let error = classify(json!({
            "message": "OpenCode Go: an empty reply, budget spent on reasoning",
            "type": "api_error"
        }));
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(
            error.details,
            Some(json!({
                "upstream": {
                    "type": "api_error",
                    "message": "OpenCode Go: an empty reply, budget spent on reasoning"
                }
            }))
        );
    }

    #[test]
    fn prose_never_changes_the_classification() {
        let cases = [
            (
                json!({"type":"api_error","message":"do not retry"}),
                "model-error",
                false,
            ),
            (
                json!({"type":"api_error","message":"try again shortly"}),
                "model-error",
                false,
            ),
            (
                json!({"type":"server_error","message":"do not retry"}),
                "transport",
                true,
            ),
            (
                json!({"type":"weird_error","message":"try again"}),
                "model-error",
                false,
            ),
        ];
        for (error, code, retryable) in cases {
            let classified = classify(error.clone());
            assert_eq!(classified.code, code, "{error}");
            assert_eq!(classified.retryable, retryable, "{error}");
        }
    }

    #[test]
    fn known_tokens_keep_the_response_error_order_and_buckets() {
        let cases = [
            (json!({"type":"server_error"}), "transport", true),
            (json!({"type":"rate_limit"}), "rate-limit", true),
            (
                json!({"type":"context_length_exceeded"}),
                "context-overflow",
                false,
            ),
            (json!({"type":"authentication_error"}), "model-auth", false),
            // 类顺序与 response_error 一致:context 先于 429,429 先于 ≥500;
            // 同类内先 code 后 type。
            (
                json!({"code":"rate_limit","type":"context_length_exceeded"}),
                "context-overflow",
                false,
            ),
            (
                json!({"code":"rate_limit","type":"authentication_error"}),
                "model-auth",
                false,
            ),
            (
                json!({"code":"internal_error","type":"rate_limit"}),
                "rate-limit",
                true,
            ),
            (
                json!({"code":"authentication_error","type":"server_error"}),
                "model-auth",
                false,
            ),
        ];
        for (error, code, retryable) in cases {
            let classified = classify(error.clone());
            assert_eq!(classified.code, code, "{error}");
            assert_eq!(classified.retryable, retryable, "{error}");
            if code == "transport" {
                let td = &classified.details.as_ref().expect("transport details")["transport"];
                assert_eq!(td["source"], "sse-error-token", "{error}");
                assert!(td.get("status").is_none(), "{error}");
                assert!(
                    classified.details.as_ref().unwrap().get("upstream").is_some(),
                    "{error}"
                );
            } else {
                assert!(
                    classified
                        .details
                        .as_ref()
                        .and_then(|d| d.get("upstream"))
                        .is_some(),
                    "{error}"
                );
            }
        }
    }

    #[test]
    fn numeric_codes_fall_back_to_the_status_table() {
        let cases = [
            (json!({"code":401}), "model-auth", false, 401u64),
            (json!({"code":"403"}), "model-auth", false, 403),
            (json!({"code":429}), "rate-limit", true, 429),
            (json!({"code":"429"}), "rate-limit", true, 429),
            (json!({"code":503}), "transport", true, 503),
            (json!({"code":"529"}), "transport", true, 529),
        ];
        for (error, code, retryable, expected_status) in cases {
            let classified = classify(error.clone());
            assert_eq!(classified.code, code, "{error}");
            assert_eq!(classified.retryable, retryable, "{error}");
            if code == "transport" {
                let td = &classified.details.as_ref().expect("transport details")["transport"];
                assert_eq!(td["source"], "sse-embedded-status", "{error}");
                assert_eq!(
                    td.get("status").and_then(Value::as_u64),
                    Some(expected_status),
                    "{error}"
                );
            } else {
                assert_eq!(
                    classified.details,
                    Some(json!({"status": expected_status})),
                    "{error}"
                );
            }
        }
        // 表外状态仍是不可重试的 model-error,不是非 SSE 的 invalid-request。
        for status in [json!(400), json!(418), json!(200), json!("200")] {
            let error = classify(json!({"code": status}));
            assert_eq!(error.code, "model-error", "{status}");
            assert!(!error.retryable, "{status}");
            assert_eq!(error.details, None, "{status}");
        }
    }

    #[test]
    fn an_unknown_token_is_model_error_with_its_token_and_message() {
        let error = classify(json!({"type":"weird_error","message":"boom"}));
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(
            error.details,
            Some(json!({"upstream":{"type":"weird_error","message":"boom"}}))
        );
    }

    /// 不合法 token 被省略; 若无 message 则不写空 `upstream`, 有 message 时仅保留 message。
    #[test]
    fn an_illegal_token_is_stripped_while_bounded_message_survives() {
        let long = "x".repeat(65);
        for token in ["weird error", "bad/token", long.as_str(), "", "a\nb"] {
            let err_no_msg = classify(json!({"type":token}));
            assert_eq!(err_no_msg.code, "model-error", "{token:?}");
            assert!(!err_no_msg.retryable, "{token:?}");
            assert_eq!(err_no_msg.details, None, "{token:?}");

            let err_with_msg = classify(json!({"type":token,"message":"boom"}));
            assert_eq!(err_with_msg.code, "model-error", "{token:?}");
            assert!(!err_with_msg.retryable, "{token:?}");
            assert_eq!(
                err_with_msg.details,
                Some(json!({"upstream":{"message":"boom"}})),
                "{token:?}"
            );
        }
    }

    /// 未知键与重复 `code == type` 被剥离, 只保留受控 `upstream.{type, message}`。
    #[test]
    fn only_controlled_upstream_fields_are_copied() {
        let error = classify(json!({
            "type": "weird_error",
            "message": "boom",
            "code": "weird_error",
            "status": 500,
            "nested": {"secret": "sk-LEAK"},
            "ignored": "nope"
        }));
        assert_eq!(
            error.details,
            Some(json!({"upstream":{"type":"weird_error","message":"boom"}}))
        );
        let serialized = error.details.unwrap().to_string();
        assert!(!serialized.contains("sk-LEAK") && !serialized.contains("ignored"));
    }

    #[test]
    fn a_non_object_error_has_no_diagnostic() {
        for value in [
            json!("text"),
            json!([]),
            json!(42),
            json!(true),
            json!({"error":"nested"}),
        ] {
            let error = classify(value.clone());
            assert_eq!(error.code, "model-error", "{value}");
            assert!(!error.retryable, "{value}");
            assert_eq!(error.details, None, "{value}");
        }
    }

    #[test]
    fn an_empty_error_object_has_no_upstream() {
        let error = classify(json!({}));
        assert_eq!(error.code, "model-error");
        assert!(!error.retryable);
        assert_eq!(error.details, None);
    }

    /// `upstream.message` 在 `<= 4096` UTF-8 字节内完整保留, 超长时按安全码点边界截断。
    #[test]
    fn message_is_bounded_to_4096_utf8_bytes_at_codepoint_boundary() {
        for intact in ["a".to_owned() + &"😀".repeat(130), "汉".repeat(200)] {
            assert!(intact.len() > 512 && intact.len() <= 4096);
            let error = classify(json!({"type":"weird_error","message":intact.clone()}));
            assert_eq!(
                error.details,
                Some(json!({"upstream":{"type":"weird_error","message":intact}})),
            );
        }
        for oversized in [
            "a".to_owned() + &"😀".repeat(1200),
            "汉".repeat(2000),
            "x".repeat(64 * 1024),
        ] {
            assert!(oversized.len() > 4096);
            let error = classify(json!({"type":"weird_error","message":oversized.clone()}));
            let details = error.details.expect("upstream details");
            assert_eq!(details["upstream"]["type"], "weird_error");
            let msg = details["upstream"]["message"].as_str().unwrap();
            assert!(!msg.is_empty() && msg.len() <= 4096);
            assert!(oversized.starts_with(msg));
        }
    }
}

#[cfg(test)]
mod protocol_limits {
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::time::{Duration, Instant};

    use futures_util::StreamExt;
    use serde_json::{Value, json};

    use super::super::ChatCompletions;
    use crate::llm::Protocol;

    fn serve(body: String) -> String {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let base = format!("http://{}/v1", listener.local_addr().unwrap());
        listener.set_nonblocking(true).unwrap();
        std::thread::spawn(move || {
            let started = Instant::now();
            let socket = loop {
                match listener.accept() {
                    Ok((socket, _)) => break socket,
                    Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => {
                        if started.elapsed() > Duration::from_secs(30) {
                            return;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => return,
                }
            };
            let mut socket = socket;
            let _ = socket.set_nonblocking(false);
            let _ = socket.set_read_timeout(Some(Duration::from_secs(10)));
            let _ = socket.set_write_timeout(Some(Duration::from_secs(10)));
            let mut bytes = Vec::new();
            loop {
                let mut buffer = [0u8; 4096];
                match socket.read(&mut buffer) {
                    Ok(0) | Err(_) => break,
                    Ok(count) => bytes.extend_from_slice(&buffer[..count]),
                }
                if bytes.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let header = format!(
                "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
                body.len()
            );
            let _ = socket.write_all(header.as_bytes());
            let _ = socket.write_all(body.as_bytes());
        });
        base
    }

    fn request(base: &str, max_output: u64) -> Value {
        json!({
            "provider": {
                "baseUrl": base,
                "models": [{
                    "id": "text",
                    "contextTokens": 1_000_000,
                    "maxOutputTokens": max_output
                }]
            },
            "secret": "secret",
            "payload": {"model": "text", "messages": [], "maxOutputTokens": max_output}
        })
    }

    async fn finish(base: &str, max_output: u64) -> Result<Value, crate::errors::Error> {
        let mut stream = ChatCompletions.stream(request(base, max_output)).await?;
        let mut last = Err(crate::errors::Error::model("incomplete-stream", true));
        while let Some(event) = stream.next().await {
            last = event;
        }
        last
    }

    #[tokio::test]
    async fn tool_arguments_share_the_semantic_budget_and_limits_are_not_retryable() {
        let under = format!(
            "data: {}\n\n",
            json!({
                "choices": [{
                    "index": 0,
                    "delta": {"tool_calls": [{
                        "index": 0,
                        "id": "call-1",
                        "function": {"name": "lookup", "arguments": "c".repeat(100)}
                    }]},
                    "finish_reason": "tool_calls"
                }]
            })
        );
        let base = serve(format!("{under}data: [DONE]\n\n"));
        let event = finish(&base, 8192).await.expect("tool call result");
        assert_eq!(event["toolCalls"][0]["arguments"], "c".repeat(100));

        let piece = |text: &str| {
            format!(
                "data: {}\n\n",
                json!({"choices":[{"index":0,"delta":{"content":text},"finish_reason":null}]})
            )
        };
        // 两帧都低于 1 MiB,合计越过语义地板,所以失败码来自语义而不是单帧。
        let base = serve(format!(
            "{}{}",
            piece(&"a".repeat(600_000)),
            piece(&"a".repeat(500_000))
        ));
        let error = finish(&base, 8192).await.expect_err("semantic overflow");
        assert_eq!(error.code, "model-output-too-large");
        assert!(!error.retryable);

        let padded = format!(":{}\n\n", "x".repeat(1024));
        let base = serve(format!(
            "{padded}data: {}\n\ndata: [DONE]\n\n",
            json!({"choices":[{"index":0,"delta":{"content":"ok"},"finish_reason":"stop"}]})
        ));
        let request = json!({
            "provider": {
                "baseUrl": base,
                "models": [{
                    "id": "text",
                    "contextTokens": 1_000_000,
                    "maxOutputTokens": 8192,
                    "streamByteLimit": 1024
                }]
            },
            "secret": "secret",
            "payload": {"model": "text", "messages": [], "maxOutputTokens": 8192}
        });
        let mut stream = ChatCompletions.stream(request).await.unwrap();
        let mut error = None;
        while let Some(event) = stream.next().await {
            if let Err(found) = event {
                error = Some(found);
                break;
            }
        }
        let error = error.expect("transport overflow");
        assert_eq!(error.code, "model-stream-too-large");
        assert!(!error.retryable);
    }

    fn choice_frame(choice: Value) -> String {
        format!("data: {}\n\ndata: [DONE]\n\n", json!({"choices": [choice]}))
    }

    async fn read_all(choice: Value) -> Vec<Result<Value, crate::errors::Error>> {
        let base = serve(choice_frame(choice));
        let mut stream = ChatCompletions
            .stream(request(&base, 128))
            .await
            .expect("stream opens");
        let mut events = Vec::new();
        while let Some(event) = stream.next().await {
            events.push(event);
        }
        events
    }

    fn assert_invalid_stream(events: &[Result<Value, crate::errors::Error>]) {
        assert!(
            events.iter().all(|event| match event {
                Ok(value) => value["type"] != "result",
                Err(_) => true,
            }),
            "must not complete: {events:?}"
        );
        match events.last() {
            Some(Err(error)) => {
                assert_eq!(error.code, "invalid-stream");
                assert!(!error.retryable);
            }
            other => panic!("expected invalid-stream, got {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_string_delta_is_invalid_stream_and_does_not_complete() {
        let events = read_all(json!({"index": 0, "delta": "x", "finish_reason": "stop"})).await;
        assert_invalid_stream(&events);
    }

    #[tokio::test]
    async fn number_bool_and_array_deltas_are_invalid_stream() {
        for delta in [json!(42), json!(true), json!([])] {
            let events =
                read_all(json!({"index": 0, "delta": delta, "finish_reason": "stop"})).await;
            assert_invalid_stream(&events);
        }
    }

    #[tokio::test]
    async fn null_and_missing_deltas_still_finish() {
        let null_delta =
            read_all(json!({"index": 0, "delta": null, "finish_reason": "stop"})).await;
        let missing = read_all(json!({"index": 0, "finish_reason": "stop"})).await;
        let expected = json!({"type": "result", "text": "", "stop": "stop", "blocks": []});
        assert_eq!(null_delta.last().unwrap().as_ref().unwrap(), &expected);
        assert_eq!(missing.last().unwrap().as_ref().unwrap(), &expected);
    }

    #[tokio::test]
    async fn object_deltas_still_complete() {
        let text = read_all(json!({
            "index": 0,
            "delta": {"content": "ok"},
            "finish_reason": "stop"
        }))
        .await;
        assert_eq!(
            text.last().unwrap().as_ref().unwrap(),
            &json!({
                "type": "result",
                "text": "ok",
                "stop": "stop",
                "blocks": [{"type": "text", "text": "ok"}]
            })
        );

        let empty = read_all(json!({"index": 0, "delta": {}, "finish_reason": "stop"})).await;
        assert_eq!(
            empty.last().unwrap().as_ref().unwrap(),
            &json!({"type": "result", "text": "", "stop": "stop", "blocks": []})
        );

        let tools = read_all(json!({
            "index": 0,
            "delta": {"tool_calls": [{
                "index": 0,
                "id": "call-1",
                "function": {"name": "lookup", "arguments": "{}"}
            }]},
            "finish_reason": "tool_calls"
        }))
        .await;
        assert_eq!(
            tools.last().unwrap().as_ref().unwrap(),
            &json!({
                "type": "result",
                "text": "",
                "stop": "tools",
                "blocks": [],
                "toolCalls": [{"id": "call-1", "name": "lookup", "arguments": "{}"}]
            })
        );
    }

    #[tokio::test]
    async fn a_string_delta_fails_the_call() {
        let base = serve(choice_frame(json!({
            "index": 0,
            "delta": "x",
            "finish_reason": "stop"
        })));
        let directory = tempfile::tempdir().unwrap();
        let id = uuid::Uuid::new_v4().to_string();
        let profile = crate::define_profile(crate::ProfileOptions::new(
            "gen",
            "Answer",
            "prov/text",
        ))
        .unwrap();
        let mut opts = crate::AgentServerOptions::new(
            directory.path(),
            vec![profile],
            vec![json!({
                "id": "prov",
                "type": "chat-completions",
                "baseUrl": base,
                "auth": {"scheme": "bearer", "credentialRef": "key"},
                "models": [{"id": "text", "contextTokens": 8192, "maxOutputTokens": 128}],
            })],
        );
        opts.resolve_credential = Some(std::sync::Arc::new(|_| {
            Box::pin(async { Ok("secret".to_owned()) })
        }));
        let server = crate::create_agent_server(opts).unwrap();
        let mut s_opts = crate::CreateSessionOptions::new("gen");
        s_opts.session_id = Some(id.clone());
        let session = server.create_session(s_opts).await.unwrap();
        session.submit("hello", None, Some("r1")).await.unwrap();
        session
            .when_idle(Some(Duration::from_secs(10)))
            .await
            .expect("call should settle");
        let turns = session.turns(Some("main")).unwrap();
        assert_eq!(turns.last().unwrap()["status"], "failed");
        assert_eq!(turns.last().unwrap()["code"], "invalid-stream");
        let path = directory
            .path()
            .join("sessions")
            .join(&id)
            .join("journal.jsonl");
        let text = std::fs::read_to_string(&path).unwrap();
        let mut attempt = None;
        for line in text.lines() {
            let row: Value = serde_json::from_str(line).unwrap();
            for change in row["changes"].as_array().unwrap() {
                let change_id = change["id"].as_str().unwrap_or_default();
                if change_id.starts_with("attempt:") && change["value"]["status"] != "pending" {
                    attempt = Some(change["value"].clone());
                }
            }
        }
        let attempt = attempt.expect("terminal attempt");
        assert_eq!(attempt["status"], "failed");
        assert_eq!(
            attempt["error"],
            json!({"code": "invalid-stream", "details": {"reason": "invalid-delta"}})
        );
        server.close().await;
    }
}

#[cfg(test)]
mod pure_decoder {
    use serde_json::{Value, json};

    use super::super::ChatStreamDecoder;
    use crate::llm::sse::SseEvent;
    use crate::llm::wire::{DecoderError, SseStreamDecoder};

    fn ev(data: Value) -> SseEvent {
        SseEvent {
            event: None,
            data: data.to_string(),
        }
    }

    fn run_frames(
        disallow_tools: bool,
        frames: Vec<SseEvent>,
    ) -> Result<Vec<Value>, DecoderError> {
        let mut dec = ChatStreamDecoder::new(1024 * 1024, disallow_tools);
        let mut all = Vec::new();
        for f in frames {
            dec.push(&f, &mut all)?;
        }
        dec.finish(&mut all)?;
        Ok(all)
    }

    #[test]
    fn relay_quirks_null_fields_float_index_omitted_index_array_content_and_eof_without_done() {
        let events = run_frames(
            false,
            vec![
                // Blank data heartbeat skipped
                SseEvent { event: None, data: "   ".to_owned() },
                // reasoning_content present + object reasoning ignored (no false positive!)
                // choice.index != 0 ignored; error: null ignored; tool_calls: null & function_call: null ignored
                ev(json!({
                    "error": null,
                    "choices": [
                        {"index": 1, "delta": {"content": "ignored-choice"}},
                        {
                            "index": 0.0,
                            "delta": {
                                "reasoning_content": "plan ",
                                "reasoning": {"structured": true},
                                "content": [
                                    {"type": "thinking", "thinking": [{"text": "step2"}]},
                                    {"type": "text", "text": "hello "},
                                    {"type": "unknown_block", "foo": 1}
                                ],
                                "tool_calls": null,
                                "function_call": null
                            },
                            "finish_reason": ""
                        }
                    ]
                })),
                // reasoning_content empty falls back to delta.reasoning; choice.message fallback on null delta
                ev(json!({
                    "choices": [{
                        "index": 0,
                        "delta": null,
                        "message": {
                            "reasoning_content": "",
                            "reasoning": " step3",
                            "content": "world",
                            "tool_calls": [
                                {"index": 0.0, "id": "call_1", "type": "", "function": {"name": "search", "arguments": "{\"q\":"}},
                                {"index": 0, "id": "call_1", "type": null, "function": {"name": "search", "arguments": "\"hi\"}"}},
                                // Omitted index: brand-new id allocates slot 1
                                {"id": "call_2", "type": "function", "function": {"name": "ping", "arguments": null}},
                                // Omitted index: no id/name reuses last_slot (1)
                                {"function": {"arguments": "   "}}
                            ]
                        },
                        "finish_reason": "tool_use"
                    }]
                })),
                // Post-finish no-op frame with matching finish alias + omitted choices x_groq usage
                ev(json!({
                    "choices": [{
                        "index": 0,
                        "delta": {"content": "", "tool_calls": []},
                        "finish_reason": "tool_calls"
                    }]
                })),
                ev(json!({
                    "choices": null,
                    "usage": null,
                    "x_groq": {"usage": {"prompt_tokens": 100, "completion_tokens": 20, "prompt_cache_hit_tokens": 30}}
                })),
            ],
        )
        .expect("should succeed without [DONE]");

        let res = events.last().unwrap();
        assert_eq!(res["type"], "result");
        assert_eq!(res["stop"], "tools");
        assert_eq!(res["text"], "hello world");
        assert_eq!(
            res["toolCalls"],
            json!([
                {"id": "call_1", "name": "search", "arguments": "{\"q\":\"hi\"}"},
                {"id": "call_2", "name": "ping", "arguments": "{}"}
            ])
        );
        assert_eq!(
            res["usage"],
            json!({"input": 100, "output": 20, "cacheRead": 30})
        );
        assert_eq!(res["finalFields"], json!(["input", "output", "cacheRead"]));
    }

    #[test]
    fn strict_rejections_emit_closed_reasons_and_validate_choices_before_usage() {
        // choices validated BEFORE usage so invalid choices leaks ZERO usage events!
        let mut dec = ChatStreamDecoder::new(1024 * 1024, false);
        let mut out = Vec::new();
        let err = dec
            .push(
                &ev(json!({"choices": [null], "usage": {"prompt_tokens": 50}})),
                &mut out,
            )
            .unwrap_err();
        assert!(out.is_empty(), "must not emit usage on invalid choices");
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.code, "invalid-stream");
                assert_eq!(e.details, Some(json!({"reason": "invalid-choices"})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // Conflicting tool identity -> conflicting-tool-identity
        let err = run_frames(
            false,
            vec![ev(json!({
                "choices": [{
                    "index": 0,
                    "delta": {"tool_calls": [
                        {"index": 0, "id": "call_1", "function": {"name": "a"}},
                        {"index": 0, "id": "call_2", "function": {"name": "a"}}
                    ]},
                    "finish_reason": "tool_calls"
                }]
            }))],
        )
        .unwrap_err();
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.details, Some(json!({"reason": "conflicting-tool-identity"})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // toolChoice: "none" rejects BEFORE length clears tool calls!
        let err = run_frames(
            true,
            vec![ev(json!({
                "choices": [{
                    "index": 0,
                    "delta": {"tool_calls": [{"index": 0, "id": "c1", "function": {"name": "a", "arguments": "{"}}]},
                    "finish_reason": "length"
                }]
            }))],
        )
        .unwrap_err();
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.details, Some(json!({"reason": "disallowed-tool-call"})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // refusal -> model-error with {upstream: {type: "refusal"}}
        let err = run_frames(
            false,
            vec![ev(json!({"choices": [{"index": 0, "delta": {}, "finish_reason": "refusal"}]}))],
        )
        .unwrap_err();
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.code, "model-error");
                assert_eq!(e.details, Some(json!({"upstream": {"type": "refusal"}})));
            }
            other => panic!("unexpected {other:?}"),
        }

        // 65 tool calls -> tool-call-limit
        let mut calls = Vec::new();
        for i in 0..65 {
            calls.push(json!({"index": i, "id": format!("c{i}"), "function": {"name": "f", "arguments": "{}"}}));
        }
        let err = run_frames(
            false,
            vec![ev(json!({"choices": [{"index": 0, "delta": {"tool_calls": calls}, "finish_reason": "tool_calls"}]}))],
        )
        .unwrap_err();
        match err {
            DecoderError::Invalid(e) => {
                assert_eq!(e.details, Some(json!({"reason": "tool-call-limit"})));
            }
            other => panic!("unexpected {other:?}"),
        }
    }
}

#[test]
fn post_compaction_and_runtime_events_project_to_user_with_multimodal_and_merging() {
    // 1. Post-compaction payload with native `role: "event"` anchor, kept real tool turn,
    //    mid-history multimodal `tool_scheduling_results`, and trailing Layer 7 notices.
    let payload = json!({
        "model": "deepseek-reasoner",
        "activeModelKey": "ds/deepseek-reasoner",
        "maxOutputTokens": 2048,
        "tools": [
            {"name": "read_file", "description": "Read file", "parameters": {"type": "object"}}
        ],
        "messages": [
            {"role": "system", "content": "Sys"},
            {
                "role": "event",
                "event": "compacted_context_anchor",
                "content": "{\"summary\":\"earlier facts\"}",
                "meta": {"summaryId": "c_1", "secretMeta": "must_not_appear_on_wire"},
            },
            {
                "role": "assistant",
                "model": "ds/deepseek-reasoner",
                "content": "",
                "blocks": [{"type": "reasoning", "text": "check file"}],
                "toolCalls": [{"id": "real_1", "name": "read_file", "arguments": "{\"path\":\"a.rs\"}"}],
            },
            {
                "role": "tool",
                "callId": "real_1",
                "content": "fn main() {}",
            },
            {
                "role": "event",
                "event": "conversation_inbox_delivery",
                "content": "{\"source\":\"ci\",\"status\":\"green\"}",
                "meta": {"internalAuditId": "audit_1"},
            },
            {
                "role": "event",
                "event": "tool_scheduling_results",
                "content": "{\"settled\":[{\"name\":\"snap\"}]}",
                "parts": [
                    {"type": "text", "text": "{\"settled\":[{\"name\":\"snap\"}]}"},
                    {"type": "image", "mediaType": "image/png", "data": "iVBORw0KGgo="},
                ],
            },
            {
                "role": "event",
                "event": "task_board_notice",
                "content": "<task_board>\n[in_progress] #1 Ship\n</task_board>",
            },
            {
                "role": "event",
                "event": "tool_changes_notice",
                "content": "<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>",
            },
        ]
    });

    let wire = wire_input(&payload);
    let msgs = wire["messages"].as_array().unwrap();
    let roles: Vec<&str> = msgs.iter().filter_map(|m| m["role"].as_str()).collect();
    assert_eq!(roles, vec!["system", "user", "assistant", "tool", "user"]);

    let serialized = wire["messages"].to_string();
    assert!(!serialized.contains("compacted_context_anchor"));
    assert!(!serialized.contains("must_not_appear_on_wire"));
    assert!(!serialized.contains("audit_1"));
    assert!(!serialized.contains("\"task_board_notice\""));
    assert!(!serialized.contains("\"tool_changes_notice\""));
    assert!(!serialized.contains("\"reasoning_content\":\"\""));

    // Compaction anchor starts right after system as a plain user string.
    assert_eq!(msgs[1]["content"], json!("{\"summary\":\"earlier facts\"}"));
    // Real tool exchange stays verbatim.
    assert_eq!(msgs[2]["tool_calls"][0]["function"]["name"], json!("read_file"));
    assert_eq!(msgs[2]["reasoning_content"], json!("check file"));
    assert_eq!(msgs[3]["tool_call_id"], json!("real_1"));

    // Tail user merges inbox event + multimodal scheduling event + Layer 7 notices cleanly.
    let tail_blocks = msgs[4]["content"].as_array().unwrap();
    assert_eq!(tail_blocks.len(), 5);
    assert_eq!(
        tail_blocks[0],
        json!({
            "type": "text",
            "text": "<runtime_event name=\"conversation_inbox_delivery\">{\"source\":\"ci\",\"status\":\"green\"}</runtime_event>"
        })
    );
    assert_eq!(
        tail_blocks[1],
        json!({
            "type": "text",
            "text": "<runtime_event name=\"tool_scheduling_results\">{\"settled\":[{\"name\":\"snap\"}]}</runtime_event>"
        })
    );
    assert_eq!(
        tail_blocks[2],
        json!({"type": "image_url", "image_url": {"url": "data:image/png;base64,iVBORw0KGgo="}})
    );
    assert_eq!(
        tail_blocks[3],
        json!({"type": "text", "text": "<task_board>\n[in_progress] #1 Ship\n</task_board>"})
    );
    assert_eq!(
        tail_blocks[4],
        json!({"type": "text", "text": "<tool_changes>\nAdded groups: mcp:gh [mcp]\n</tool_changes>"})
    );

    // 2. Interleaved `[text, image, text]` real user message preserves exact part order when
    //    preceded by `compacted_context_anchor`, and broken image parts never emit `content: []`.
    let interleaved = json!({
        "messages": [
            {"role": "system", "content": "Sys"},
            {
                "role": "event",
                "event": "compacted_context_anchor",
                "content": "Compacted prefix",
            },
            {
                "role": "user",
                "content": "ignored fallback",
                "parts": [
                    {"type": "text", "text": "Before image"},
                    {"type": "image", "mediaType": "image/png", "data": "AAAA"},
                    {"type": "text", "text": "After image"},
                ],
            },
        ]
    });
    let w2 = wire_input(&interleaved);
    let m2 = w2["messages"].as_array().unwrap();
    assert_eq!(m2.len(), 2);
    assert_eq!(
        m2[1]["content"],
        json!([
            {"type": "text", "text": "Compacted prefix"},
            {"type": "text", "text": "Before image"},
            {"type": "image_url", "image_url": {"url": "data:image/png;base64,AAAA"}},
            {"type": "text", "text": "After image"},
        ])
    );

    // Broken image part (missing mediaType / empty data) must never emit empty `content: []`.
    let broken_img = json!({
        "messages": [
            {
                "role": "user",
                "content": "",
                "parts": [
                    {"type": "image", "data": "AAAA"},
                    {"type": "image", "mediaType": "image/png", "data": ""},
                ],
            }
        ]
    });
    let w3 = wire_input(&broken_img);
    assert_eq!(w3["messages"][0], json!({"role": "user", "content": ""}));

    // Native `role: "event"` after plain assistant projects as a separate `user` message.
    let after_asst = json!({
        "messages": [
            {"role": "user", "content": "Hi"},
            {"role": "assistant", "content": "First"},
            {
                "role": "event",
                "event": "conversation_inbox_delivery",
                "content": "Done",
            },
        ]
    });
    let w4 = wire_input(&after_asst);
    let m4 = w4["messages"].as_array().unwrap();
    assert_eq!(m4.len(), 3);
    assert_eq!(m4[1], json!({"role": "assistant", "content": "First"}));
    assert_eq!(
        m4[2],
        json!({"role": "user", "content": "<runtime_event name=\"conversation_inbox_delivery\">Done</runtime_event>"})
    );
}
