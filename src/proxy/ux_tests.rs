use super::{
    handle_proxy, handle_status, spawn_idle_watcher, AppState, ColdStartUx, LifecycleState, Probe,
};
use crate::budget::DailyBudget;
use crate::cloud::{CloudError, CloudProvider, VmState};
use async_trait::async_trait;
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::State,
    http::{header, HeaderMap, HeaderName, HeaderValue, Method, Request, StatusCode},
    response::{IntoResponse, Response},
    routing::{get, post},
    Router,
};
use futures_util::{Stream, StreamExt};
use std::{
    net::IpAddr,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex as StdMutex,
    },
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, Notify, RwLock};

const UPSTREAM_SSE: &str =
    "data: {\"choices\":[{\"delta\":{\"content\":\"hello\"}}]}\n\ndata: [DONE]\n\n";

struct FakeVm {
    state: Mutex<VmState>,
    public_ip: Mutex<Option<IpAddr>>,
    start_calls: AtomicUsize,
    stop_calls: AtomicUsize,
    fail_start: bool,
    start_gate: Option<Arc<Notify>>,
}

impl FakeVm {
    fn new(state: VmState, fail_start: bool) -> Arc<Self> {
        Arc::new(Self {
            state: Mutex::new(state),
            public_ip: Mutex::new(None),
            start_calls: AtomicUsize::new(0),
            stop_calls: AtomicUsize::new(0),
            fail_start,
            start_gate: None,
        })
    }

    fn gated(state: VmState) -> (Arc<Self>, Arc<Notify>) {
        let gate = Arc::new(Notify::new());
        let vm = Arc::new(Self {
            state: Mutex::new(state),
            public_ip: Mutex::new(None),
            start_calls: AtomicUsize::new(0),
            stop_calls: AtomicUsize::new(0),
            fail_start: false,
            start_gate: Some(Arc::clone(&gate)),
        });
        (vm, gate)
    }
}

#[async_trait]
impl CloudProvider for FakeVm {
    fn name(&self) -> &'static str {
        "fake"
    }

    async fn get_status(&self) -> Result<VmState, CloudError> {
        Ok(*self.state.lock().await)
    }

    async fn get_public_ip(&self) -> Result<Option<IpAddr>, CloudError> {
        Ok(*self.public_ip.lock().await)
    }

    async fn start_vm(&self) -> Result<(), CloudError> {
        self.start_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(gate) = &self.start_gate {
            gate.notified().await;
        }
        if self.fail_start {
            return Err(CloudError::Api {
                status: 429,
                body: "SECRET-PROVIDER-DETAIL".to_owned(),
            });
        }
        *self.state.lock().await = VmState::Starting;
        Ok(())
    }

    async fn stop_vm(&self) -> Result<(), CloudError> {
        self.stop_calls.fetch_add(1, Ordering::SeqCst);
        *self.state.lock().await = VmState::Stopped;
        Ok(())
    }
}

struct Seen {
    authorization: Option<String>,
    accept_encoding: Option<String>,
    proxy_token_present: bool,
    connection_present: bool,
    client_hop_present: bool,
    proxy_authorization_present: bool,
}

#[derive(Default)]
struct UpstreamState {
    ready: AtomicBool,
    health_calls: AtomicUsize,
    seen: StdMutex<Vec<Seen>>,
    headers_started: Notify,
    headers_release: Notify,
    error_body_started: Notify,
    error_body_release: Notify,
}

struct Upstream {
    url: String,
    state: Arc<UpstreamState>,
}

fn record(state: &UpstreamState, headers: &HeaderMap) {
    state.seen.lock().unwrap().push(Seen {
        authorization: headers
            .get(header::AUTHORIZATION)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        accept_encoding: headers
            .get(header::ACCEPT_ENCODING)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned),
        proxy_token_present: headers.contains_key("x-serverlessify-proxy-token"),
        connection_present: headers.contains_key("connection"),
        client_hop_present: headers.contains_key("x-client-hop"),
        proxy_authorization_present: headers.contains_key("proxy-authorization"),
    });
}

async fn health(State(state): State<Arc<UpstreamState>>) -> StatusCode {
    state.health_calls.fetch_add(1, Ordering::SeqCst);
    if state.ready.load(Ordering::SeqCst) {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

async fn completions(
    State(state): State<Arc<UpstreamState>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    record(&state, &headers);
    let body = String::from_utf8_lossy(&body);
    if body.contains("stall_before_headers") {
        state.headers_started.notify_one();
        state.headers_release.notified().await;
    }
    if body.contains("stall_error_body") {
        let error_state = Arc::clone(&state);
        let error_body = futures_util::stream::once(async move {
            error_state.error_body_started.notify_one();
            error_state.error_body_release.notified().await;
            Ok::<Bytes, std::convert::Infallible>(Bytes::from_static(
                br#"{"error":{"message":"context too long"}}"#,
            ))
        });
        return Response::builder()
            .status(StatusCode::BAD_REQUEST)
            .header(header::CONTENT_TYPE, "application/json")
            .body(Body::from_stream(error_body))
            .unwrap();
    }
    if body.contains("force_error") {
        return (
            StatusCode::BAD_REQUEST,
            [(header::CONTENT_TYPE, "application/json")],
            r#"{"error":{"message":"context too long"}}"#,
        )
            .into_response();
    }
    if body.contains(r#""stream":true"#) {
        return Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/event-stream")
            .header("connection", "x-upstream-hop, keep-alive")
            .header("x-upstream-hop", "remove")
            .header("keep-alive", "timeout=5")
            .header("proxy-authenticate", "Basic realm=example")
            .body(Body::from(UPSTREAM_SSE))
            .unwrap();
    }
    (
        [(header::CONTENT_TYPE, "application/json")],
        r#"{"choices":[{"message":{"content":"hello"}}]}"#,
    )
        .into_response()
}

async fn models(State(state): State<Arc<UpstreamState>>, headers: HeaderMap) -> &'static str {
    record(&state, &headers);
    if headers.contains_key("x-test-stall") {
        state.headers_started.notify_one();
        state.headers_release.notified().await;
    }
    r#"{"data":[{"id":"qwen4-35b"}]}"#
}

async fn spawn_upstream(ready: bool) -> Upstream {
    let state = Arc::new(UpstreamState::default());
    state.ready.store(ready, Ordering::SeqCst);
    let app = Router::new()
        .route("/health", get(health))
        .route("/v1/chat/completions", post(completions))
        .route("/v1/completions", post(completions))
        .route("/v1/embeddings", post(completions))
        .route("/v1/models", get(models))
        .with_state(Arc::clone(&state));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    Upstream {
        url: format!("http://{address}"),
        state,
    }
}
async fn spawn_health_then_drop_upstream() -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut health, _) = listener.accept().await.unwrap();
        read_request_headers(&mut health).await;
        health
            .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
            .await
            .unwrap();
        drop(health);

        let (mut upstream, _) = listener.accept().await.unwrap();
        read_request_headers(&mut upstream).await;
    });
    format!("http://{address}")
}
async fn spawn_truncated_response(health_first: bool) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        if health_first {
            let (mut health, _) = listener.accept().await.unwrap();
            read_request_headers(&mut health).await;
            health
                .write_all(b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await
                .unwrap();
            drop(health);
        }

        let (mut upstream, _) = listener.accept().await.unwrap();
        read_request_headers(&mut upstream).await;
        upstream
            .write_all(
                b"HTTP/1.1 200 OK\r\ntransfer-encoding: chunked\r\nconnection: close\r\n\r\n5\r\nhello\r\n",
            )
            .await
            .unwrap();
    });
    format!("http://{address}")
}

async fn read_request_headers(stream: &mut tokio::net::TcpStream) {
    let mut bytes = Vec::new();
    let mut chunk = [0; 1024];
    while !bytes.windows(4).any(|window| window == b"\r\n\r\n") {
        let read = stream.read(&mut chunk).await.unwrap();
        assert_ne!(read, 0);
        bytes.extend_from_slice(&chunk[..read]);
    }
}

fn base_state(vm: Arc<FakeVm>, target_url: &str, lifecycle: LifecycleState) -> AppState {
    AppState {
        provider: vm,
        target_url: RwLock::new(target_url.to_owned()),
        health_path: "/health".to_owned(),
        idle_timeout: Duration::from_secs(3600),
        cold_start_timeout: Duration::from_secs(5),
        admin_token: None,
        proxy_token: None,
        proxy_token_header: HeaderName::from_static("x-serverlessify-proxy-token"),
        http_client: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        health_client: reqwest::Client::builder()
            .connect_timeout(Duration::from_millis(300))
            .timeout(Duration::from_millis(500))
            .build()
            .unwrap(),
        in_flight: AtomicUsize::new(0),
        idle_stop_blockers: AtomicUsize::new(0),
        last_activity_epoch: AtomicU64::new(AppState::now_epoch()),
        lifecycle: Mutex::new(lifecycle),
        ready_notify: Notify::new(),
        ux: ColdStartUx {
            upstream_auth: Some(HeaderValue::from_static("Bearer upstream-key")),
            status_interval: Duration::from_millis(40),
            poll_interval: Duration::from_millis(20),
            ..ColdStartUx::default()
        },
        budget: DailyBudget::disabled(),
        fallback_keepalive_idle: Duration::from_secs(900),
        window: None,
    }
}

fn completion_request(path: &str, body: &str) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri(path)
        .header(header::HOST, "127.0.0.1")
        .header(header::CONTENT_TYPE, "application/json")
        .header(header::AUTHORIZATION, "Bearer client-key")
        .header("x-serverlessify-proxy-token", "proxy-secret")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

fn chat_request(body: &str) -> Request<Body> {
    completion_request("/v1/chat/completions", body)
}

fn legacy_completion_request(body: &str) -> Request<Body> {
    completion_request("/v1/completions", body)
}

fn models_request() -> Request<Body> {
    Request::builder()
        .uri("/v1/models")
        .header(header::HOST, "127.0.0.1")
        .body(Body::empty())
        .unwrap()
}
fn stalled_models_request() -> Request<Body> {
    Request::builder()
        .uri("/v1/models")
        .header(header::HOST, "127.0.0.1")
        .header("x-test-stall", "true")
        .body(Body::empty())
        .unwrap()
}

async fn drain(response: Response) {
    to_bytes(response.into_body(), usize::MAX).await.unwrap();
}

type EventStream = std::pin::Pin<Box<dyn Stream<Item = Result<Bytes, axum::Error>> + Send>>;

fn event_stream(response: Response) -> EventStream {
    Box::pin(response.into_body().into_data_stream())
}

async fn next_chunk(stream: &mut EventStream) -> String {
    let chunk = tokio::time::timeout(Duration::from_secs(5), stream.next())
        .await
        .expect("no chunk within 5s")
        .expect("stream ended early")
        .unwrap();
    String::from_utf8(chunk.to_vec()).unwrap()
}

async fn read_to_end(stream: &mut EventStream) -> String {
    let mut out = String::new();
    tokio::time::timeout(Duration::from_secs(10), async {
        while let Some(chunk) = stream.next().await {
            out.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
    })
    .await
    .expect("stream did not finish within 10s");
    out
}

async fn wait_for(condition: impl Fn() -> bool) {
    tokio::time::timeout(Duration::from_secs(5), async {
        while !condition() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("condition not reached within 5s");
}

async fn status_json(state: &Arc<AppState>) -> serde_json::Value {
    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("127.0.0.1"));
    let response = handle_status(State(Arc::clone(state)), headers).await;
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn cold_stream_narrates_the_start_then_relays_the_model_output() {
    let upstream = spawn_upstream(false).await;
    let (vm, start_gate) = FakeVm::gated(VmState::Stopped);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","stream":true}"#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let mut stream = event_stream(response);

    let first = next_chunk(&mut stream).await;
    assert!(first.contains(r#""reasoning""#));
    assert!(first.contains(r#""model":"qwen4-35b""#));
    assert!(first.contains("powering on the GPU VM"), "{first}");
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);

    wait_for(|| vm.start_calls.load(Ordering::SeqCst) == 1).await;
    let during = status_json(&state).await;
    assert_eq!(during["lifecycle"], "starting");
    assert_eq!(during["phase"], "powering_on");
    assert!(during["cold_start_elapsed_secs"].is_u64());

    start_gate.notify_one();
    let mut narration = String::new();
    while !narration.contains("loading the model onto the GPU") {
        narration.push_str(&next_chunk(&mut stream).await);
    }
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 1);

    upstream.state.ready.store(true, Ordering::SeqCst);
    let rest = read_to_end(&mut stream).await;
    assert!(rest.contains("the model server is ready"));
    assert!(rest.ends_with(UPSTREAM_SSE));
    wait_for(|| state.in_flight.load(Ordering::SeqCst) == 0).await;

    let after = status_json(&state).await;
    assert_eq!(after["lifecycle"], "running");
    assert!(after["phase"].is_null());
    assert!(after["cold_start_elapsed_secs"].is_null());
}

#[tokio::test]
async fn cold_stream_failure_is_an_sse_error_without_provider_details() {
    let upstream = spawn_upstream(false).await;
    let vm = FakeVm::new(VmState::Stopped, true);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","stream":true}"#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = read_to_end(&mut event_stream(response)).await;

    assert!(body.contains("cold start failed: Failed to start VM"));
    assert!(!body.contains("SECRET-PROVIDER-DETAIL"));
    assert!(body.ends_with("data: [DONE]\n\n"));
    wait_for(|| state.in_flight.load(Ordering::SeqCst) == 0).await;
}

#[tokio::test]
async fn upstream_rejection_after_the_start_is_an_sse_error() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(vm, &upstream.url, LifecycleState::Stopped));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"stream":true,"force_error":true}"#),
    )
    .await;
    let body = read_to_end(&mut event_stream(response)).await;

    assert!(body.contains("upstream returned HTTP 400: context too long"));
    assert!(body.ends_with("data: [DONE]\n\n"));
}
#[tokio::test]
async fn cold_stream_transport_failure_ends_with_error_and_marks_lifecycle_uncertain() {
    let target_url = spawn_health_then_drop_upstream().await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(vm, &target_url, LifecycleState::Stopped));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"stream":true}"#),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = read_to_end(&mut event_stream(response)).await;

    assert!(
        body.contains("upstream request failed after cold start"),
        "{body}"
    );
    assert!(body.ends_with("data: [DONE]\n\n"), "{body}");
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Uncertain
    ));
}
#[tokio::test]
async fn cold_stream_body_failure_emits_error_and_marks_lifecycle_uncertain() {
    let target_url = spawn_truncated_response(true).await;
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Stopped, false),
        &target_url,
        LifecycleState::Stopped,
    ));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"stream":true}"#),
    )
    .await;
    let body = read_to_end(&mut event_stream(response)).await;

    assert!(body.contains("upstream stream interrupted"), "{body}");
    assert!(body.ends_with("data: [DONE]\n\n"), "{body}");
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Uncertain
    ));
}

#[tokio::test]
async fn forwarded_response_body_failure_marks_lifecycle_uncertain() {
    let target_url = spawn_truncated_response(false).await;
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        &target_url,
        LifecycleState::Running,
    ));

    let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(to_bytes(response.into_body(), usize::MAX).await.is_err());
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Uncertain
    ));
}
#[tokio::test]
async fn client_request_body_failure_does_not_mark_lifecycle_uncertain() {
    let upstream = spawn_upstream(true).await;
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        &upstream.url,
        LifecycleState::Running,
    ));
    let body = Body::from_stream(futures_util::stream::iter([
        Ok::<_, std::io::Error>(Bytes::from_static(b"partial")),
        Err(std::io::Error::new(
            std::io::ErrorKind::ConnectionReset,
            "client body failed",
        )),
    ]));
    let request = Request::builder()
        .method(Method::POST)
        .uri("/v1/embeddings")
        .header(header::HOST, "127.0.0.1")
        .body(body)
        .unwrap();

    let response = handle_proxy(State(Arc::clone(&state)), request).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Running
    ));
}

#[tokio::test]
async fn non_streaming_completion_waits_for_the_vm_and_returns_plain_json() {
    let upstream = spawn_upstream(false).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let ready = Arc::clone(&upstream.state);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        ready.ready.store(true, Ordering::SeqCst);
    });
    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","stream":false}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(
        &body[..],
        br#"{"choices":[{"message":{"content":"hello"}}]}"#
    );
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn legacy_completion_stream_waits_silently_then_relays_upstream_events() {
    let upstream = spawn_upstream(false).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let ready = Arc::clone(&upstream.state);
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(200)).await;
        ready.ready.store(true, Ordering::SeqCst);
    });
    let response = handle_proxy(
        State(Arc::clone(&state)),
        legacy_completion_request(r#"{"model":"qwen4-35b","stream":true}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    assert_eq!(&body[..], UPSTREAM_SSE.as_bytes());
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn running_vm_streams_straight_through_without_narration() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Running, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Running,
    ));

    let mut request = chat_request(r#"{"model":"qwen4-35b","stream":true}"#);
    request.headers_mut().insert(
        "connection",
        HeaderValue::from_static("x-client-hop, keep-alive"),
    );
    request
        .headers_mut()
        .insert("x-client-hop", HeaderValue::from_static("remove"));
    request.headers_mut().insert(
        "proxy-authorization",
        HeaderValue::from_static("Basic client"),
    );
    let response = handle_proxy(State(Arc::clone(&state)), request).await;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    for name in [
        "connection",
        "keep-alive",
        "proxy-authenticate",
        "x-upstream-hop",
    ] {
        assert!(!response.headers().contains_key(name), "{name}");
    }
    let body = read_to_end(&mut event_stream(response)).await;

    assert_eq!(body, UPSTREAM_SSE);
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 0);
    wait_for(|| state.in_flight.load(Ordering::SeqCst) == 0).await;
    let seen = upstream.state.seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert!(!seen[0].connection_present);
    assert!(!seen[0].client_hop_present);
    assert!(!seen[0].proxy_authorization_present);
}

#[tokio::test]
async fn proxy_bearer_replaces_client_credentials_on_every_path() {
    let upstream = spawn_upstream(true).await;
    let running = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        &upstream.url,
        LifecycleState::Running,
    ));
    let cold = Arc::new(base_state(
        FakeVm::new(VmState::Stopped, false),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let body = r#"{"model":"qwen4-35b","stream":true}"#;
    for state in [&running, &cold] {
        let response = handle_proxy(State(Arc::clone(state)), chat_request(body)).await;
        read_to_end(&mut event_stream(response)).await;
    }
    let model_request = models_request();
    let response = handle_proxy(State(Arc::clone(&running)), model_request).await;
    to_bytes(response.into_body(), usize::MAX).await.unwrap();

    let seen = upstream.state.seen.lock().unwrap();
    assert_eq!(seen.len(), 3);
    for request in seen.iter() {
        assert_eq!(
            request.authorization.as_deref(),
            Some("Bearer upstream-key")
        );
        assert!(!request.proxy_token_present);
    }
    assert_eq!(seen[1].accept_encoding.as_deref(), Some("identity"));
}

#[tokio::test]
async fn tokenless_loopback_proxy_rejects_browser_origins_and_rebound_hosts() {
    let upstream = spawn_upstream(true).await;
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        &upstream.url,
        LifecycleState::Running,
    ));
    let mut origin_request = models_request();
    origin_request.headers_mut().insert(
        "origin",
        HeaderValue::from_static("https://attacker.example"),
    );
    let mut cross_site_request = models_request();
    cross_site_request
        .headers_mut()
        .insert("sec-fetch-site", HeaderValue::from_static("cross-site"));
    let mut rebound_host_request = models_request();
    rebound_host_request
        .headers_mut()
        .insert(header::HOST, HeaderValue::from_static("attacker.example"));

    for request in [origin_request, cross_site_request, rebound_host_request] {
        let response = handle_proxy(State(Arc::clone(&state)), request).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN);
    }
    assert!(upstream.state.seen.lock().unwrap().is_empty());
}

#[tokio::test]
async fn tokenless_loopback_proxy_allows_nonbrowser_local_requests() {
    let upstream = spawn_upstream(true).await;
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        &upstream.url,
        LifecycleState::Running,
    ));
    let mut request = models_request();
    request
        .headers_mut()
        .insert("sec-fetch-site", HeaderValue::from_static("none"));

    let response = handle_proxy(State(Arc::clone(&state)), request).await;
    assert_eq!(response.status(), StatusCode::OK);
    drain(response).await;
}
#[tokio::test]
async fn tokenless_loopback_proxy_allows_ipv6_host() {
    let upstream = spawn_upstream(true).await;
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        &upstream.url,
        LifecycleState::Running,
    ));
    let mut request = models_request();
    request
        .headers_mut()
        .insert(header::HOST, HeaderValue::from_static("[::1]"));

    let response = handle_proxy(State(Arc::clone(&state)), request).await;

    assert_eq!(response.status(), StatusCode::OK);
    drain(response).await;
}

#[tokio::test]
async fn malformed_upstream_request_does_not_make_running_lifecycle_uncertain() {
    let state = Arc::new(base_state(
        FakeVm::new(VmState::Running, false),
        "http://127.0.0.1:8000",
        LifecycleState::Running,
    ));
    let request = Request::builder()
        .method(Method::OPTIONS)
        .uri("*")
        .header(header::HOST, "127.0.0.1")
        .body(Body::empty())
        .unwrap();

    let response = handle_proxy(State(Arc::clone(&state)), request).await;

    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Running
    ));
}

#[tokio::test]
async fn status_endpoint_reports_without_waking_the_vm() {
    let upstream = spawn_upstream(false).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let mut headers = HeaderMap::new();
    headers.insert(header::HOST, HeaderValue::from_static("127.0.0.1"));
    let response = handle_status(State(Arc::clone(&state)), headers).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    let status: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(status["lifecycle"], "stopped");
    assert!(status["phase"].is_null());
    assert_eq!(status["in_flight"], 0);
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn status_endpoint_requires_the_proxy_token_when_one_is_set() {
    let upstream = spawn_upstream(false).await;
    let mut state = base_state(
        FakeVm::new(VmState::Stopped, false),
        &upstream.url,
        LifecycleState::Stopped,
    );
    state.proxy_token = Some("proxy-secret".to_owned());
    let state = Arc::new(state);

    let denied = handle_status(State(Arc::clone(&state)), HeaderMap::new()).await;
    assert_eq!(denied.status(), StatusCode::UNAUTHORIZED);

    let mut headers = HeaderMap::new();
    headers.insert(
        "x-serverlessify-proxy-token",
        HeaderValue::from_static("proxy-secret"),
    );
    let allowed = handle_status(State(state), headers).await;
    assert_eq!(allowed.status(), StatusCode::OK);
}

#[tokio::test]
async fn client_disconnect_during_the_cold_start_releases_the_request() {
    let upstream = spawn_upstream(false).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","stream":true}"#),
    )
    .await;
    let mut stream = event_stream(response);
    next_chunk(&mut stream).await;
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);

    drop(stream);
    wait_for(|| state.in_flight.load(Ordering::SeqCst) == 0).await;
    wait_for(|| vm.start_calls.load(Ordering::SeqCst) == 1).await;
}

async fn disconnect_during_cold_relay(body: &str, error_body: bool) {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));
    let response = handle_proxy(State(Arc::clone(&state)), chat_request(body)).await;
    let mut stream = event_stream(response);
    next_chunk(&mut stream).await;

    let started = if error_body {
        &upstream.state.error_body_started
    } else {
        &upstream.state.headers_started
    };
    tokio::time::timeout(Duration::from_secs(2), started.notified())
        .await
        .expect("upstream did not reach the stalled await");

    drop(stream);
    let released = tokio::time::timeout(Duration::from_millis(300), async {
        while state.in_flight.load(Ordering::SeqCst) != 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    if error_body {
        upstream.state.error_body_release.notify_one();
    } else {
        upstream.state.headers_release.notify_one();
    }
    assert!(released.is_ok(), "disconnect retained the in-flight guard");
}

#[tokio::test]
async fn cold_stream_disconnect_cancels_upstream_header_wait() {
    disconnect_during_cold_relay(
        r#"{"model":"qwen4-35b","stream":true,"stall_before_headers":true}"#,
        false,
    )
    .await;
}

#[tokio::test]
async fn cold_stream_disconnect_cancels_upstream_error_body_wait() {
    disconnect_during_cold_relay(
        r#"{"model":"qwen4-35b","stream":true,"stall_error_body":true}"#,
        true,
    )
    .await;
}

async fn probe_of(target_url: &str) -> Probe {
    let state = base_state(
        FakeVm::new(VmState::Running, false),
        target_url,
        LifecycleState::Running,
    );
    state.probe_upstream().await
}

#[tokio::test]
async fn probe_tells_a_booting_vm_from_a_loading_model() {
    let refused = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        drop(listener);
        format!("http://{address}")
    };
    assert_eq!(probe_of(&refused).await, Probe::ServiceStarting);

    let accepts_then_closes = {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                drop(socket);
            }
        });
        format!("http://{address}")
    };
    assert_eq!(probe_of(&accepts_then_closes).await, Probe::ServiceStarting);

    let upstream = spawn_upstream(false).await;
    assert_eq!(probe_of(&upstream.url).await, Probe::ServiceStarting);
    upstream.state.ready.store(true, Ordering::SeqCst);
    assert_eq!(probe_of(&upstream.url).await, Probe::Healthy);
}

#[tokio::test]
async fn configured_target_health_check_ignores_provider_public_ip_mismatch() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    *vm.public_ip.lock().await = Some("192.0.2.42".parse().unwrap());
    let mut state = base_state(Arc::clone(&vm), &upstream.url, LifecycleState::Stopped);
    state.cold_start_timeout = Duration::from_secs(1);
    state.ux.poll_interval = Duration::from_millis(5);
    let state = Arc::new(state);

    let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;

    assert_eq!(response.status(), StatusCode::OK);
    drain(response).await;
    assert!(upstream.state.health_calls.load(Ordering::SeqCst) > 0);
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn completions_only_mode_keeps_other_requests_from_waking_the_vm() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let mut state = base_state(Arc::clone(&vm), &upstream.url, LifecycleState::Stopped);
    state.ux.wake_on_completions_only = true;
    let state = Arc::new(state);

    let activity_before = state.last_activity_epoch.load(Ordering::Relaxed);
    let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        state.last_activity_epoch.load(Ordering::Relaxed),
        activity_before
    );
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 0);

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","stream":true}"#),
    )
    .await;
    let body = read_to_end(&mut event_stream(response)).await;
    assert!(body.ends_with(UPSTREAM_SSE));
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 1);

    let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;
    assert_eq!(response.status(), StatusCode::OK);
}

#[tokio::test]
async fn completions_only_mode_leaves_the_idle_clock_to_completions() {
    for (completions_only, probe_refreshes) in [(true, false), (false, true)] {
        let upstream = spawn_upstream(true).await;
        let mut state = base_state(
            FakeVm::new(VmState::Running, false),
            &upstream.url,
            LifecycleState::Running,
        );
        state.ux.wake_on_completions_only = completions_only;
        let state = Arc::new(state);
        let age_the_clock = || {
            state
                .last_activity_epoch
                .store(AppState::now_epoch() - 600, Ordering::Relaxed)
        };

        age_the_clock();
        let activity_before = state.last_activity_epoch.load(Ordering::Relaxed);
        let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        drain(response).await;
        assert_eq!(
            state.last_activity_epoch.load(Ordering::Relaxed) == activity_before,
            completions_only,
            "completions_only={completions_only}"
        );
        assert_eq!(
            state.idle_secs() < 5,
            probe_refreshes,
            "completions_only={completions_only}"
        );

        age_the_clock();
        let response = handle_proxy(
            State(Arc::clone(&state)),
            chat_request(r#"{"model":"qwen4-35b","stream":false}"#),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        drain(response).await;
        assert!(state.idle_secs() < 5, "completions_only={completions_only}");
    }
}

#[tokio::test]
async fn periodic_probes_cannot_keep_an_idle_vm_powered_on() {
    for (completions_only, expect_stopped) in [(true, true), (false, false)] {
        let upstream = spawn_upstream(true).await;
        let vm = FakeVm::new(VmState::Running, false);
        let mut state = base_state(Arc::clone(&vm), &upstream.url, LifecycleState::Running);
        state.idle_timeout = Duration::from_secs(60);
        state.ux.wake_on_completions_only = completions_only;
        let state = Arc::new(state);
        state
            .last_activity_epoch
            .store(AppState::now_epoch() - 60, Ordering::Relaxed);

        drain(handle_proxy(State(Arc::clone(&state)), models_request()).await).await;
        spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

        let window = Duration::from_millis(if expect_stopped { 5000 } else { 300 });
        let started = Instant::now();
        while started.elapsed() < window && vm.stop_calls.load(Ordering::SeqCst) == 0 {
            drain(handle_proxy(State(Arc::clone(&state)), models_request()).await).await;
            tokio::time::sleep(Duration::from_millis(10)).await;
        }

        assert_eq!(
            vm.stop_calls.load(Ordering::SeqCst),
            usize::from(expect_stopped),
            "completions_only={completions_only}"
        );
    }
}
#[tokio::test]
async fn noncompletion_request_does_not_block_idle_stop_in_completions_only_mode() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Running, false);
    let mut state = base_state(Arc::clone(&vm), &upstream.url, LifecycleState::Running);
    state.idle_timeout = Duration::ZERO;
    state.ux.wake_on_completions_only = true;
    let state = Arc::new(state);
    let request_state = Arc::clone(&state);
    let request =
        tokio::spawn(
            async move { handle_proxy(State(request_state), stalled_models_request()).await },
        );

    tokio::time::timeout(
        Duration::from_secs(1),
        upstream.state.headers_started.notified(),
    )
    .await
    .unwrap();
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    let stopped = tokio::time::timeout(Duration::from_millis(250), async {
        while vm.stop_calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;

    assert!(
        stopped.is_ok(),
        "idle stop waited for a non-completion request"
    );
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);
    upstream.state.headers_release.notify_one();
    let response = request.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drain(response).await;
    wait_for(|| state.in_flight.load(Ordering::SeqCst) == 0).await;
}
#[tokio::test]
async fn completion_request_still_blocks_idle_stop_in_completions_only_mode() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Running, false);
    let mut state = base_state(Arc::clone(&vm), &upstream.url, LifecycleState::Running);
    state.idle_timeout = Duration::ZERO;
    state.ux.wake_on_completions_only = true;
    let state = Arc::new(state);
    let request_state = Arc::clone(&state);
    let request = tokio::spawn(async move {
        handle_proxy(
            State(request_state),
            chat_request(r#"{"stream":false,"stall_before_headers":true}"#),
        )
        .await
    });

    tokio::time::timeout(
        Duration::from_secs(1),
        upstream.state.headers_started.notified(),
    )
    .await
    .unwrap();
    assert_eq!(state.idle_stop_blockers.load(Ordering::SeqCst), 1);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert_eq!(vm.stop_calls.load(Ordering::SeqCst), 0);

    upstream.state.headers_release.notify_one();
    let response = request.await.unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    drain(response).await;
    wait_for(|| vm.stop_calls.load(Ordering::SeqCst) == 1).await;
}
