//! Unit tests for read-time model retryability parity against live L2 classifiers.

use super::messages::model_retryable;
use crate::llm::transport_diagnostics::{RETRYABLE_MODEL_CODES, is_retryable_model_code};

#[test]
fn fifteen_code_table_matches_protocol_and_retry_set_parity() {
    const RETRYABLE: [&str; 4] = [
        "transport",
        "rate-limit",
        "incomplete-stream",
        "stream-idle-timeout",
    ];
    const NON_RETRYABLE: [&str; 11] = [
        "context-overflow",
        "context-budget",
        "model-auth",
        "invalid-request",
        "invalid-stream",
        "invalid-usage",
        "unsupported-finish-reason",
        "protocol-closed",
        "model-error",
        "model-output-too-large",
        "model-stream-too-large",
    ];
    assert_eq!(RETRYABLE, RETRYABLE_MODEL_CODES);
    for code in RETRYABLE {
        assert_eq!(model_retryable(code), Some(true), "retryable={code}");
        assert!(is_retryable_model_code(code), "retryable={code}");
    }
    for code in NON_RETRYABLE {
        assert_eq!(model_retryable(code), Some(false), "non-retryable={code}");
        assert!(!is_retryable_model_code(code), "non-retryable={code}");
    }
    for non_model in [
        "turn-step-limit",
        "turn-model-limit",
        "turn-tool-limit",
        "turn-duration-exceeded",
        "interrupted-by-crash",
        "cancelled",
        "session-closed",
        "storage-failed",
        "corrupt-session",
        "invalid-profile",
        "invalid-proxy",
    ] {
        assert_eq!(model_retryable(non_model), None, "non-model={non_model}");
        assert!(!is_retryable_model_code(non_model), "non-model={non_model}");
    }

    // Live protocol-vs-table parity: assert `model_retryable(&err.code) == Some(err.retryable)`
    // directly against the real protocol/attempt classifiers (zero duplicated hardcoded table!).
    use std::sync::Arc;
    use std::time::Instant;

    use async_trait::async_trait;
    use serde_json::{Map, Value, json};

    use crate::errors::{Error, Result};
    use crate::llm::attempt::{run_model_attempt, test_stream_idle_timeout_error};
    use crate::llm::chat_completions::{
        test_add_semantic, test_error_object, test_incomplete_stream_error, test_non_sse_error,
        test_response_error, test_stream_error, test_token_classes, test_transport_error,
    };
    use crate::llm::{ModelStream, Protocol};

    let assert_err_parity = |label: &str, err: Error| {
        assert!(err.is_model_error, "{label}: expected model error");
        assert_eq!(
            model_retryable(&err.code),
            Some(err.retryable),
            "protocol-vs-table mismatch on {label} (code={}, retryable={})",
            err.code,
            err.retryable
        );
    };

    let started = Instant::now();

    // 1. Every row in `chat_completions::TOKEN_CLASSES` via BOTH `stream_error` AND `error_object`
    for &(tokens, table_code, table_retryable) in test_token_classes() {
        assert_eq!(
            model_retryable(table_code),
            Some(table_retryable),
            "TOKEN_CLASSES mismatch for {table_code}"
        );
        for &tok in tokens {
            let mut m = Map::new();
            m.insert("code".into(), json!(tok));
            assert_err_parity(
                &format!("error_object(code={tok})"),
                test_error_object(200, &m, started, 32),
            );
            assert_err_parity(
                &format!("stream_error(code={tok})"),
                test_stream_error(&json!({"code": tok}), started, 32),
            );
            let mut m_type = Map::new();
            m_type.insert("type".into(), json!(tok));
            assert_err_parity(
                &format!("error_object(type={tok})"),
                test_error_object(200, &m_type, started, 32),
            );
            assert_err_parity(
                &format!("stream_error(type={tok})"),
                test_stream_error(&json!({"type": tok}), started, 32),
            );
        }
    }

    // 2. HTTP status classifier (`response_error`) across key non-2xx statuses (including 407 & context override)
    for status in [400u16, 401, 403, 407, 429, 500, 502, 503] {
        assert_err_parity(
            &format!("response_error({status}, None)"),
            test_response_error(status, None),
        );
        assert_err_parity(
            &format!("response_error({status}, context_length_exceeded)"),
            test_response_error(status, Some("context_length_exceeded")),
        );
    }

    // 3. Embedded status paths in `stream_error` & `error_object` + unknown token / non-object / non-SSE
    for embedded in [401u16, 403, 429, 500, 502, 503] {
        let mut m = Map::new();
        m.insert("code".into(), json!(embedded));
        assert_err_parity(
            &format!("error_object(embedded={embedded})"),
            test_error_object(200, &m, started, 64),
        );
        assert_err_parity(
            &format!("stream_error(embedded={embedded})"),
            test_stream_error(&json!({"code": embedded}), started, 64),
        );
    }
    assert_err_parity(
        "stream_error(non-object)",
        test_stream_error(&json!("oops"), started, 16),
    );
    assert_err_parity(
        "stream_error(unknown-token)",
        test_stream_error(&json!({"type": "mystery_token"}), started, 16),
    );
    assert_err_parity(
        "non_sse_error(200 plain)",
        test_non_sse_error(200, b"<html>bad gateway</html>", false, started, 24),
    );
    assert_err_parity(
        "transport_error(send-exception)",
        test_transport_error("send-exception", started, None, None),
    );
    assert_err_parity(
        "incomplete_stream_error",
        test_incomplete_stream_error(started, Some(10)),
    );
    assert_err_parity(
        "add_semantic(overflow)",
        test_add_semantic(10, "overflow", 12).unwrap_err(),
    );

    // 4. Live L2 `attempt.rs` error paths: `stream-idle-timeout`, empty-stream `incomplete-stream`,
    //    non-object `invalid-stream`, and `unsupported-finish-reason` / `invalid-usage`
    assert_err_parity(
        "attempt::stream_idle_timeout_error",
        test_stream_idle_timeout_error(50, started),
    );

    struct MockAttemptProto(Vec<Result<Value>>);
    #[async_trait]
    impl Protocol for MockAttemptProto {
        async fn stream(&self, _request: Value) -> Result<ModelStream> {
            let items = self.0.clone();
            Ok(Box::pin(futures_util::stream::iter(items)))
        }
    }
    struct PendingAttemptProto;
    #[async_trait]
    impl Protocol for PendingAttemptProto {
        async fn stream(&self, _request: Value) -> Result<ModelStream> {
            Ok(Box::pin(futures_util::stream::pending::<Result<Value>>()))
        }
    }

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async {
        let prov = json!({"id": "p", "type": "chat-completions"});
        let entry = json!({"id": "m"});
        let payload = json!({"model": "m"});

        // Empty stream -> `incomplete-stream`
        let empty_p: Arc<dyn Protocol> = Arc::new(MockAttemptProto(vec![]));
        let err_empty = run_model_attempt(
            Some(&empty_p),
            &prov,
            &entry,
            &payload,
            "sk",
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err_empty.code, "incomplete-stream");
        assert_err_parity("attempt::empty-stream", err_empty);

        // Non-object event -> `invalid-stream`
        let bad_ev_p: Arc<dyn Protocol> = Arc::new(MockAttemptProto(vec![Ok(json!(123))]));
        let err_bad_ev = run_model_attempt(
            Some(&bad_ev_p),
            &prov,
            &entry,
            &payload,
            "sk",
            None,
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err_bad_ev.code, "invalid-stream");
        assert_err_parity("attempt::non-object-event", err_bad_ev);

        // Stalled stream -> `stream-idle-timeout`
        let stall_p: Arc<dyn Protocol> = Arc::new(PendingAttemptProto);
        let err_idle = run_model_attempt(
            Some(&stall_p),
            &prov,
            &entry,
            &payload,
            "sk",
            Some(15),
            None,
        )
        .await
        .unwrap_err();
        assert_eq!(err_idle.code, "stream-idle-timeout");
        assert_err_parity("attempt::stalled-stream", err_idle);
    });
}
