use super::{
    handle_proxy, handle_status, spawn_idle_watcher, AppState, ColdStartUx, LifecycleState, Probe,
};
use crate::cloud::{CloudError, CloudProvider, VmState};
use async_trait::async_trait;
use axum::{
    body::{to_bytes, Body, Bytes},
    extract::State,
    http::{header, HeaderMap, HeaderValue, Method, Request, StatusCode},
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

    fn gated(state: VmState) -> (Arc<Self>, Arc<Notify>) {
        let gate = Arc::new(Notify::new());
        let vm = Arc::new(Self {
            state: Mutex::new(state),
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
    r#"{"data":[{"id":"qwen4-35b"}]}"#
}

async fn spawn_upstream(ready: bool) -> Upstream {
    let state = Arc::new(UpstreamState::default());
    state.ready.store(ready, Ordering::SeqCst);
    let app = Router::new()
        .route("/health", get(health))
        .route("/v1/chat/completions", post(completions))
        .route("/v1/completions", post(completions))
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

fn base_state(vm: Arc<FakeVm>, target_url: &str, lifecycle: LifecycleState) -> AppState {
    AppState {
        provider: vm,
        target_url: RwLock::new(target_url.to_owned()),
        health_path: "/health".to_owned(),
        idle_timeout: Duration::from_secs(3600),
        cold_start_timeout: Duration::from_secs(5),
        admin_token: None,
        proxy_token: None,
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
        last_activity_epoch: AtomicU64::new(AppState::now_epoch()),
        lifecycle: Mutex::new(lifecycle),
        ready_notify: Notify::new(),
        ux: ColdStartUx {
            upstream_auth: Some(HeaderValue::from_static("Bearer upstream-key")),
            status_interval: Duration::from_millis(40),
            poll_interval: Duration::from_millis(20),
            ..ColdStartUx::default()
        },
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
    let response = handle_status(State(Arc::clone(state)), HeaderMap::new()).await;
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
async fn running_vm_streams_straight_through_without_narration() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Running, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Running,
    ));

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","stream":true}"#),
    )
    .await;
    assert_eq!(
        response.headers()[header::CONTENT_TYPE],
        "text/event-stream"
    );
    let body = read_to_end(&mut event_stream(response)).await;

    assert_eq!(body, UPSTREAM_SSE);
    assert_eq!(vm.start_calls.load(Ordering::SeqCst), 0);
    wait_for(|| state.in_flight.load(Ordering::SeqCst) == 0).await;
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
    let models_request = Request::builder()
        .uri("/v1/models")
        .header(header::AUTHORIZATION, "Bearer client-key")
        .body(Body::empty())
        .unwrap();
    let response = handle_proxy(State(Arc::clone(&running)), models_request).await;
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
async fn status_endpoint_reports_without_waking_the_vm() {
    let upstream = spawn_upstream(false).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let state = Arc::new(base_state(
        Arc::clone(&vm),
        &upstream.url,
        LifecycleState::Stopped,
    ));

    let response = handle_status(State(Arc::clone(&state)), HeaderMap::new()).await;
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
async fn completions_only_mode_keeps_other_requests_from_waking_the_vm() {
    let upstream = spawn_upstream(true).await;
    let vm = FakeVm::new(VmState::Stopped, false);
    let mut state = base_state(Arc::clone(&vm), &upstream.url, LifecycleState::Stopped);
    state.ux.wake_on_completions_only = true;
    let state = Arc::new(state);

    let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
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
        let response = handle_proxy(State(Arc::clone(&state)), models_request()).await;
        assert_eq!(response.status(), StatusCode::OK);
        drain(response).await;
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
