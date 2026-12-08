//! OpenAI-style server-sent-event helpers. While the VM behind the proxy cold-starts, a streaming
//! chat client is answered at once with `200 text/event-stream` and fed status chunks, so its
//! first-event and idle watchdogs keep seeing progress instead of a silent socket.

use axum::body::Bytes;
use http::Method;
use serde_json::{json, Value};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

/// A request that asked for a streamed chat completion.
pub(super) struct StreamingCompletion {
    pub model: String,
}

fn route(path: &str) -> &str {
    path.split('?').next().unwrap_or(path).trim_end_matches('/')
}

/// True for the OpenAI completion routes whose bodies are buffered.
pub(super) fn is_completion_call(method: &Method, path: &str) -> bool {
    let route = route(path);
    method == Method::POST
        && (route.ends_with("/chat/completions") || route.ends_with("/completions"))
}
pub(super) fn is_chat_completion_call(method: &Method, path: &str) -> bool {
    method == Method::POST && route(path).ends_with("/chat/completions")
}

pub(super) fn parse_streaming_completion(body: &[u8]) -> Option<StreamingCompletion> {
    let value: Value = serde_json::from_slice(body).ok()?;
    if value.get("stream")?.as_bool()? {
        let model = value
            .get("model")
            .and_then(Value::as_str)
            .unwrap_or("serverlessify")
            .to_owned();
        Some(StreamingCompletion { model })
    } else {
        None
    }
}

pub(super) fn new_stream_id() -> String {
    let millis = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_millis();
    format!("chatcmpl-serverlessify-{millis}")
}

fn event(value: &Value) -> Bytes {
    Bytes::from(format!("data: {value}\n\n"))
}

/// A chat-completion chunk whose delta carries `text` in the `reasoning` field, the name current
/// vLLM uses for chain-of-thought, so clients render it as live thinking in the same block as the
/// model's own reasoning rather than as part of the final answer.
pub(super) fn status_chunk(id: &str, model: &str, seq: u64, text: &str) -> Bytes {
    let delta = if seq == 0 {
        json!({ "role": "assistant", "reasoning": text })
    } else {
        json!({ "reasoning": text })
    };
    event(&json!({
        "id": id,
        "object": "chat.completion.chunk",
        "created": SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default().as_secs(),
        "model": model,
        "choices": [{ "index": 0, "delta": delta, "finish_reason": null }],
    }))
}

/// An OpenAI-shaped error event followed by the stream terminator.
pub(super) fn error_events(message: &str) -> Bytes {
    let mut out = format!(
        "data: {}\n\n",
        json!({ "error": { "message": message, "type": "serverlessify_error", "code": "upstream_unavailable" } })
    );
    out.push_str("data: [DONE]\n\n");
    Bytes::from(out)
}

/// Pulls `error.message` out of an upstream JSON error body, falling back to the raw text.
pub(super) fn upstream_error_message(status: u16, body: &str) -> String {
    let detail = serde_json::from_str::<Value>(body)
        .ok()
        .and_then(|value| {
            value
                .pointer("/error/message")
                .or_else(|| value.get("message"))
                .or_else(|| value.get("detail"))
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .unwrap_or_else(|| body.trim().chars().take(500).collect());
    format!("upstream returned HTTP {status}: {detail}")
}

pub(super) fn format_elapsed(elapsed: Duration) -> String {
    let secs = elapsed.as_secs();
    format!("{}:{:02}", secs / 60, secs % 60)
}

/// Cold-start errors reach chat clients; provider API bodies and ids stay in the proxy log, so only
/// the leading "Failed to …" clause of a provider failure is shown.
pub(super) fn public_cold_start_error(message: &str) -> String {
    let shown = match message.split_once(": ") {
        Some((head, _)) if head.starts_with("Failed to") => head,
        _ => message,
    };
    format!("cold start failed: {shown}")
}

#[cfg(test)]
mod tests {
    use super::*;

    fn data_json(event: &Bytes) -> Value {
        let text = std::str::from_utf8(event).unwrap();
        let payload = text.strip_prefix("data: ").unwrap().trim_end();
        serde_json::from_str(payload).unwrap()
    }

    #[test]
    fn only_streaming_post_completions_qualify() {
        assert!(is_completion_call(&Method::POST, "/v1/chat/completions"));
        assert!(is_completion_call(&Method::POST, "/v1/completions?x=1"));
        assert!(is_completion_call(
            &Method::POST,
            "/openai/v1/chat/completions/"
        ));
        assert!(!is_completion_call(&Method::GET, "/v1/chat/completions"));
        assert!(!is_completion_call(&Method::POST, "/v1/embeddings"));

        let streaming =
            parse_streaming_completion(br#"{"model":"qwen4-35b","stream":true}"#).unwrap();
        assert_eq!(streaming.model, "qwen4-35b");
        assert!(parse_streaming_completion(br#"{"model":"m","stream":false}"#).is_none());
        assert!(parse_streaming_completion(br#"{"model":"m"}"#).is_none());
        assert!(parse_streaming_completion(br#"{"stream":"yes"}"#).is_none());
        assert!(parse_streaming_completion(b"not json").is_none());
        assert_eq!(
            parse_streaming_completion(br#"{"stream":true}"#)
                .unwrap()
                .model,
            "serverlessify"
        );
    }

    #[test]
    fn status_chunks_are_valid_openai_deltas_carrying_reasoning() {
        let first = data_json(&status_chunk("chatcmpl-x", "qwen4-35b", 0, "powering on"));
        assert_eq!(first["object"], "chat.completion.chunk");
        assert_eq!(first["model"], "qwen4-35b");
        assert_eq!(first["choices"][0]["delta"]["role"], "assistant");
        assert_eq!(first["choices"][0]["delta"]["reasoning"], "powering on");
        assert!(first["choices"][0]["finish_reason"].is_null());

        let later = data_json(&status_chunk("chatcmpl-x", "qwen4-35b", 3, "."));
        assert!(later["choices"][0]["delta"].get("role").is_none());
        assert_eq!(later["choices"][0]["delta"]["reasoning"], ".");
        assert!(later["choices"][0]["delta"].get("content").is_none());
    }

    #[test]
    fn error_events_end_with_the_stream_terminator() {
        let events = error_events("cold start timed out");
        let text = std::str::from_utf8(&events).unwrap();
        let (first, rest) = text.split_once("\n\n").unwrap();
        let error: Value = serde_json::from_str(first.strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(error["error"]["message"], "cold start timed out");
        assert_eq!(rest, "data: [DONE]\n\n");
    }

    #[test]
    fn upstream_errors_surface_the_server_message() {
        assert_eq!(
            upstream_error_message(400, r#"{"error":{"message":"context too long"}}"#),
            "upstream returned HTTP 400: context too long"
        );
        assert_eq!(
            upstream_error_message(502, "bad gateway\n"),
            "upstream returned HTTP 502: bad gateway"
        );
    }

    #[test]
    fn cold_start_errors_hide_provider_details() {
        assert_eq!(
            public_cold_start_error(
                "Failed to start VM: Scaleway API error 429: {\"org\":\"c3b6\"}"
            ),
            "cold start failed: Failed to start VM"
        );
        assert_eq!(
            public_cold_start_error("Cold start timed out after 900s waiting for upstream health"),
            "cold start failed: Cold start timed out after 900s waiting for upstream health"
        );
        assert_eq!(
            public_cold_start_error("VM state is uncertain; refusing request"),
            "cold start failed: VM state is uncertain; refusing request"
        );
    }

    #[test]
    fn elapsed_is_minutes_and_zero_padded_seconds() {
        assert_eq!(format_elapsed(Duration::from_secs(0)), "0:00");
        assert_eq!(format_elapsed(Duration::from_secs(65)), "1:05");
        assert_eq!(format_elapsed(Duration::from_secs(754)), "12:34");
    }
}
