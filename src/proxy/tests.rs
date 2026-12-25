use super::{
    cut_at, forwarded, handle_proxy, handle_register, handle_status, run_proxy, spawn_idle_watcher,
    upstream_client, AppState, ColdStartUx, LifecycleState, ProxyConfig, RegisterPayload,
};
use crate::budget::DailyBudget;
use crate::cloud::{CloudError, CloudProvider, VmState};
use crate::window::{self, tests::edit, Record, Start, Window};
use async_trait::async_trait;
use axum::{
    body::Body,
    extract::State,
    http::{header, HeaderMap, HeaderName, Request, StatusCode},
    response::IntoResponse,
    routing::{any, get, post},
    Json, Router,
};
use futures_util::StreamExt;
use std::net::IpAddr;
use std::path::PathBuf;
use std::{
    sync::{
        atomic::{AtomicU64, AtomicUsize, Ordering},
        Arc,
    },
    time::{Duration, Instant},
};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex, Notify, RwLock};

struct TestProvider {
    state: Mutex<VmState>,
    public_ip: Mutex<Option<IpAddr>>,
    status_delay: Mutex<Duration>,
    status_delay_from_call: AtomicUsize,
    status_calls: AtomicUsize,
    stop_delay: Mutex<Duration>,
    start_calls: AtomicUsize,
    stop_calls: AtomicUsize,
    start_started: Notify,
    start_release: Notify,
    stop_started: Notify,
    stop_state_after_accept: Mutex<VmState>,
    gate_start: bool,
    out_of_stock: bool,
    activation_used: bool,
}

impl TestProvider {
    fn new(state: VmState, gate_start: bool, gate_stop: bool) -> Self {
        Self {
            state: Mutex::new(state),
            public_ip: Mutex::new(None),
            status_delay: Mutex::new(Duration::ZERO),
            status_delay_from_call: AtomicUsize::new(1),
            status_calls: AtomicUsize::new(0),
            stop_delay: Mutex::new(Duration::ZERO),
            start_calls: AtomicUsize::new(0),
            stop_calls: AtomicUsize::new(0),
            start_started: Notify::new(),
            start_release: Notify::new(),
            stop_started: Notify::new(),
            stop_state_after_accept: Mutex::new(if gate_stop {
                VmState::Stopping
            } else {
                VmState::Stopped
            }),
            gate_start,
            out_of_stock: false,
            activation_used: false,
        }
    }
}

#[async_trait]
impl CloudProvider for TestProvider {
    fn name(&self) -> &'static str {
        "test"
    }

    fn can_restart(&self) -> bool {
        !self.activation_used
    }

    async fn get_status(&self) -> Result<VmState, CloudError> {
        let call = self.status_calls.fetch_add(1, Ordering::SeqCst) + 1;
        if call >= self.status_delay_from_call.load(Ordering::SeqCst) {
            let delay = *self.status_delay.lock().await;
            if !delay.is_zero() {
                tokio::time::sleep(delay).await;
            }
        }
        Ok(*self.state.lock().await)
    }

    async fn get_public_ip(&self) -> Result<Option<IpAddr>, CloudError> {
        Ok(*self.public_ip.lock().await)
    }

    async fn start_vm(&self) -> Result<(), CloudError> {
        self.start_calls.fetch_add(1, Ordering::SeqCst);
        if self.activation_used {
            return Err(CloudError::ActivationUsed);
        }
        if self.out_of_stock {
            return Err(CloudError::Api {
                status: 412,
                body: r#"{"type": "out_of_stock", "resource": "GPU-1"}"#.to_owned(),
            });
        }
        *self.state.lock().await = VmState::Starting;
        if self.gate_start {
            self.start_started.notify_one();
            self.start_release.notified().await;
        }
        *self.state.lock().await = VmState::Running;
        Ok(())
    }

    async fn stop_vm(&self) -> Result<(), CloudError> {
        self.stop_calls.fetch_add(1, Ordering::SeqCst);
        let next_state = *self.stop_state_after_accept.lock().await;
        *self.state.lock().await = next_state;
        self.stop_started.notify_one();
        let delay = *self.stop_delay.lock().await;
        if !delay.is_zero() {
            tokio::time::sleep(delay).await;
        }
        Ok(())
    }
}

fn test_state(
    provider: Arc<TestProvider>,
    target_url: &str,
    lifecycle: LifecycleState,
    idle_timeout: Duration,
    cold_start_timeout: Duration,
    admin_token: Option<&str>,
) -> Arc<AppState> {
    test_state_with_proxy_token(
        provider,
        target_url,
        lifecycle,
        idle_timeout,
        cold_start_timeout,
        admin_token,
        None,
    )
}

fn test_state_with_proxy_token(
    provider: Arc<TestProvider>,
    target_url: &str,
    lifecycle: LifecycleState,
    idle_timeout: Duration,
    cold_start_timeout: Duration,
    admin_token: Option<&str>,
    proxy_token: Option<&str>,
) -> Arc<AppState> {
    Arc::new(AppState {
        provider,
        target_url: RwLock::new(target_url.to_owned()),
        health_path: "/health".to_owned(),
        idle_timeout,
        cold_start_timeout,
        admin_token: admin_token.map(str::to_owned),
        proxy_token: proxy_token.map(str::to_owned),
        proxy_token_header: HeaderName::from_static("x-serverlessify-proxy-token"),
        http_client: reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .build()
            .unwrap(),
        health_client: reqwest::Client::builder()
            .timeout(Duration::from_millis(500))
            .build()
            .unwrap(),
        in_flight: AtomicUsize::new(0),
        idle_stop_blockers: AtomicUsize::new(0),
        last_activity_epoch: AtomicU64::new(AppState::now_epoch()),
        lifecycle: Mutex::new(lifecycle),
        ready_notify: Notify::new(),
        ux: ColdStartUx::default(),
        budget: DailyBudget::disabled(),
        fallback_keepalive_idle: Duration::from_secs(900),
        window: None,
    })
}

fn registration_headers(token: &str) -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert("x-serverlessify-token", token.parse().unwrap());
    headers
}

fn get_request(path: &str) -> Request<Body> {
    Request::builder()
        .uri(path)
        .header("host", "127.0.0.1")
        .body(Body::empty())
        .unwrap()
}

async fn start_upstream() -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/model-metadata",
            get(|headers: HeaderMap| async move {
                assert!(!headers.contains_key("x-serverlessify-proxy-token"));
                r#"{"model":"upstream-model"}"#
            }),
        )
        .fallback(any(|| async { "proxied" }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), task)
}
async fn start_upstream_with_stream(
    stream_started: Arc<Notify>,
    stream_release: Arc<Notify>,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/stream",
            get({
                move || {
                    let stream_started = Arc::clone(&stream_started);
                    let stream_release = Arc::clone(&stream_release);
                    async move {
                        let stream = futures_util::stream::unfold(
                            (stream_started, stream_release, 0_u8),
                            |(started, release, phase)| async move {
                                match phase {
                                    0 => {
                                        started.notify_one();
                                        Some((
                                            Ok::<_, std::io::Error>(b"first".to_vec()),
                                            (started, release, 1),
                                        ))
                                    }
                                    1 => {
                                        release.notified().await;
                                        Some((
                                            Ok::<_, std::io::Error>(b"last".to_vec()),
                                            (started, release, 2),
                                        ))
                                    }
                                    _ => None,
                                }
                            },
                        );
                        Body::from_stream(stream)
                    }
                }
            }),
        )
        .fallback(any(|| async { "proxied" }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    (format!("http://{address}"), task)
}

async fn start_upstream_with_disconnect(
    slow_started: Arc<Notify>,
    slow_release: Arc<Notify>,
) -> (String, tokio::task::JoinHandle<()>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            let slow_started = Arc::clone(&slow_started);
            let slow_release = Arc::clone(&slow_release);
            tokio::spawn(async move {
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                loop {
                    let bytes = match stream.read(&mut buffer).await {
                        Ok(0) | Err(_) => return,
                        Ok(bytes) => bytes,
                    };
                    request.extend_from_slice(&buffer[..bytes]);
                    if request.windows(4).any(|window| window == b"\r\n\r\n") {
                        break;
                    }
                }

                let request_line = String::from_utf8_lossy(&request);
                if request_line.starts_with("GET /slow ") {
                    slow_started.notify_one();
                    slow_release.notified().await;
                    return;
                }

                let body = if request_line.starts_with("GET /health ") {
                    "ok"
                } else {
                    "proxied"
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                let _ = stream.write_all(response.as_bytes()).await;
            });
        }
    });
    (format!("http://{address}"), task)
}

#[tokio::test]
async fn registration_requires_authorization() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let initial_target = "http://192.0.2.10:8000";
    let state = test_state(
        provider,
        initial_target,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        None,
    );
    let response = handle_register(
        State(Arc::clone(&state)),
        HeaderMap::new(),
        Json(RegisterPayload {
            target_url: "http://192.0.2.10:8000".to_owned(),
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(*state.target_url.read().await, initial_target);

    let protected_state = test_state(
        Arc::new(TestProvider::new(VmState::Running, false, false)),
        initial_target,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        Some("expected-token"),
    );
    let response = handle_register(
        State(Arc::clone(&protected_state)),
        registration_headers("wrong-token"),
        Json(RegisterPayload {
            target_url: initial_target.to_owned(),
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(*protected_state.target_url.read().await, initial_target);
}
#[test]
fn registration_rejects_client_supplied_metadata() {
    let payload = serde_json::from_value::<RegisterPayload>(serde_json::json!({
        "target_url": "http://192.0.2.10:8000",
        "metadata": { "public_ip": "192.0.2.10" }
    }));

    assert!(payload.is_err());
}

#[tokio::test]
async fn registration_without_public_ip_accepts_loopback_target() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let target_url = "http://127.0.0.1:8000";
    let state = test_state(
        provider,
        target_url,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        Some("test-registration-key"),
    );
    let response = handle_register(
        State(Arc::clone(&state)),
        registration_headers("test-registration-key"),
        Json(RegisterPayload {
            target_url: target_url.to_owned(),
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(*state.target_url.read().await, target_url);
}

#[tokio::test]
async fn registration_rejects_target_not_matching_provider_ip() {
    let initial_target = "http://192.0.2.9:8000";
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    *provider.public_ip.lock().await = Some("192.0.2.9".parse().unwrap());
    let state = test_state(
        provider,
        initial_target,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        Some("test-registration-key"),
    );
    let response = handle_register(
        State(Arc::clone(&state)),
        registration_headers("test-registration-key"),
        Json(RegisterPayload {
            target_url: "http://192.0.2.10:8000".to_owned(),
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(*state.target_url.read().await, initial_target);
}

#[tokio::test]
async fn registration_retries_when_provider_ip_is_unavailable() {
    let initial_target = "http://192.0.2.9:8000";
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let state = test_state(
        provider,
        initial_target,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        Some("test-registration-key"),
    );
    let response = handle_register(
        State(Arc::clone(&state)),
        registration_headers("test-registration-key"),
        Json(RegisterPayload {
            target_url: "http://192.0.2.10:8000".to_owned(),
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(*state.target_url.read().await, initial_target);
}

#[tokio::test]
async fn registration_rejects_untrusted_target() {
    let initial_target = "http://192.0.2.10:8000";
    let rejected_targets = [
        "http://203.0.113.8:8000",
        "http://192.0.2.10:9000",
        "https://192.0.2.10:8000",
        "http://192.0.2.10:8000/api",
        "http://user:pass@192.0.2.10:8000",
    ];

    for target_url in rejected_targets {
        let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
        *provider.public_ip.lock().await = Some("192.0.2.10".parse().unwrap());
        let state = test_state(
            provider,
            initial_target,
            LifecycleState::Running,
            Duration::from_secs(60),
            Duration::from_secs(1),
            Some("test-registration-key"),
        );
        let response = handle_register(
            State(Arc::clone(&state)),
            registration_headers("test-registration-key"),
            Json(RegisterPayload {
                target_url: target_url.to_owned(),
            }),
        )
        .await
        .into_response();

        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{target_url}");
        assert_eq!(
            *state.target_url.read().await,
            initial_target,
            "{target_url}"
        );
    }
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    *provider.public_ip.lock().await = Some("192.0.2.10".parse().unwrap());
    let state = test_state(
        provider,
        "http://192.0.2.9:8000",
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        Some("test-registration-key"),
    );
    let response = handle_register(
        State(Arc::clone(&state)),
        registration_headers("test-registration-key"),
        Json(RegisterPayload {
            target_url: "http://192.0.2.10:8000".to_owned(),
        }),
    )
    .await
    .into_response();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(*state.target_url.read().await, "http://192.0.2.10:8000");
}

#[tokio::test]
async fn registration_stores_canonical_ipv4_ipv6_and_https_origins() {
    let cases = [
        (
            "http://192.0.2.10:8000",
            "http://192.0.2.10:8000\\",
            "192.0.2.10",
            "http://192.0.2.10:8000",
        ),
        (
            "http://[2001:db8::10]:8000",
            "http://[2001:db8::10]:8000\\",
            "2001:db8::10",
            "http://[2001:db8::10]:8000",
        ),
        (
            "https://192.0.2.10:8443",
            "https://192.0.2.10:8443",
            "192.0.2.10",
            "https://192.0.2.10:8443",
        ),
    ];

    for (current_url, target_url, ip, expected_url) in cases {
        let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
        *provider.public_ip.lock().await = Some(ip.parse().unwrap());
        let state = test_state(
            provider,
            current_url,
            LifecycleState::Running,
            Duration::from_secs(60),
            Duration::from_secs(1),
            Some("test-registration-key"),
        );
        let response = handle_register(
            State(Arc::clone(&state)),
            registration_headers("test-registration-key"),
            Json(RegisterPayload {
                target_url: target_url.to_owned(),
            }),
        )
        .await
        .into_response();

        assert_eq!(response.status(), StatusCode::OK, "{target_url}");
        assert_eq!(*state.target_url.read().await, expected_url, "{target_url}");
    }
}

#[tokio::test]
async fn request_waits_for_idle_stop_before_restart() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_secs(30),
        None,
    );
    state.last_activity_epoch.store(0, Ordering::Relaxed);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_secs(15));

    tokio::time::timeout(Duration::from_secs(2), provider.stop_started.notified())
        .await
        .unwrap();
    assert_eq!(*provider.state.lock().await, VmState::Stopping);

    let mut request = Box::pin(handle_proxy(State(Arc::clone(&state)), get_request("/")));
    assert!(
        tokio::time::timeout(Duration::from_millis(150), &mut request)
            .await
            .is_err(),
        "request completed before provider stop completed"
    );

    *provider.state.lock().await = VmState::Stopped;
    let response = tokio::time::timeout(Duration::from_secs(4), request)
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    assert_eq!(*provider.state.lock().await, VmState::Running);
    upstream_task.abort();
}

#[tokio::test]
async fn streamed_response_keeps_request_in_flight_until_body_finishes() {
    let stream_started = Arc::new(Notify::new());
    let stream_release = Arc::new(Notify::new());
    let (target_url, upstream_task) =
        start_upstream_with_stream(Arc::clone(&stream_started), Arc::clone(&stream_release)).await;
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_secs(2),
        None,
    );
    let response = handle_proxy(State(Arc::clone(&state)), get_request("/stream")).await;

    tokio::time::timeout(Duration::from_secs(2), stream_started.notified())
        .await
        .unwrap();
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);

    let mut body = response.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.as_ref(), b"first");

    let mut next = Box::pin(body.next());
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut next)
            .await
            .is_err(),
        "stream completed before the upstream released its final chunk"
    );
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);

    stream_release.notify_one();
    let last = tokio::time::timeout(Duration::from_secs(2), &mut next)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(last.as_ref(), b"last");
    drop(next);
    assert!(tokio::time::timeout(Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .is_none());
    drop(body);
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 0);
    let response = handle_proxy(State(Arc::clone(&state)), get_request("/stream")).await;
    tokio::time::timeout(Duration::from_secs(2), stream_started.notified())
        .await
        .unwrap();
    let mut abandoned_body = response.into_body().into_data_stream();
    let first = tokio::time::timeout(Duration::from_secs(2), abandoned_body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(first.as_ref(), b"first");
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 1);
    drop(abandoned_body);
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 0);
    stream_release.notify_one();
    upstream_task.abort();
}

#[tokio::test]
async fn idle_stop_confirmation_bounds_slow_status_queries() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    *provider.status_delay.lock().await = Duration::from_secs(2);
    let state = test_state(
        provider,
        "http://127.0.0.1:1",
        LifecycleState::Stopping,
        Duration::from_secs(1),
        Duration::from_millis(100),
        None,
    );

    assert!(matches!(
        tokio::time::timeout(
            Duration::from_millis(500),
            state.wait_for_vm_stopped(Instant::now()),
        )
        .await,
        Ok(Err(VmState::Unknown))
    ));
}

#[tokio::test]
async fn idle_stop_confirmation_does_not_reuse_stale_running_status() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    *provider.status_delay.lock().await = Duration::from_secs(2);
    provider.status_delay_from_call.store(2, Ordering::SeqCst);
    let state = test_state(
        provider.clone(),
        "http://127.0.0.1:1",
        LifecycleState::Stopping,
        Duration::from_secs(1),
        Duration::from_millis(1500),
        None,
    );

    assert!(matches!(
        tokio::time::timeout(
            Duration::from_secs(2),
            state.wait_for_vm_stopped(Instant::now()),
        )
        .await,
        Ok(Err(VmState::Unknown))
    ));
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn idle_stop_request_is_bounded() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    *provider.stop_delay.lock().await = Duration::from_secs(2);
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_millis(100),
        None,
    );
    state.last_activity_epoch.store(0, Ordering::Relaxed);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    tokio::time::timeout(Duration::from_secs(2), provider.stop_started.notified())
        .await
        .unwrap();
    let response = tokio::time::timeout(
        Duration::from_millis(500),
        handle_proxy(State(Arc::clone(&state)), get_request("/")),
    )
    .await
    .unwrap();

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Uncertain
    ));
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn idle_stop_request_timeout_retries_when_vm_remains_running() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    *provider.stop_state_after_accept.lock().await = VmState::Running;
    *provider.stop_delay.lock().await = Duration::from_secs(2);
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_millis(100),
        None,
    );
    state.last_activity_epoch.store(0, Ordering::Relaxed);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if provider.stop_calls.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    assert!(provider.stop_calls.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn idle_stop_confirmation_timeout_retries_after_status_recovers() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    *provider.stop_state_after_accept.lock().await = VmState::Running;
    *provider.status_delay.lock().await = Duration::from_secs(2);
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_millis(100),
        None,
    );
    state.last_activity_epoch.store(0, Ordering::Relaxed);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(250));

    tokio::time::timeout(Duration::from_secs(2), provider.stop_started.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if provider.status_calls.load(Ordering::SeqCst) > 0
                && !matches!(&*state.lifecycle.lock().await, LifecycleState::Stopping)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    *provider.status_delay.lock().await = Duration::ZERO;
    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if provider.stop_calls.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    assert!(provider.stop_calls.load(Ordering::SeqCst) >= 2);
}

#[tokio::test]
async fn upstream_failure_keeps_idle_shutdown_retryable() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_millis(100),
        None,
    );
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    let response = handle_proxy(State(Arc::clone(&state)), get_request("/")).await;
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
    let body = response
        .into_body()
        .into_data_stream()
        .next()
        .await
        .unwrap()
        .unwrap();
    assert_eq!(body.as_ref(), b"Upstream request failed");

    tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            if provider.stop_calls.load(Ordering::SeqCst) >= 1
                && matches!(&*state.lifecycle.lock().await, LifecycleState::Stopped)
            {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn idle_stop_retries_when_provider_still_reports_running() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    *provider.stop_state_after_accept.lock().await = VmState::Running;
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Running,
        Duration::from_secs(1),
        Duration::from_millis(100),
        None,
    );
    state.last_activity_epoch.store(0, Ordering::Relaxed);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    tokio::time::timeout(Duration::from_secs(2), provider.stop_started.notified())
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if provider.stop_calls.load(Ordering::SeqCst) >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();

    assert!(provider.stop_calls.load(Ordering::SeqCst) >= 2);
    assert_eq!(*provider.state.lock().await, VmState::Running);
}

struct StrictUpstream {
    status: AtomicUsize,
    strays: AtomicUsize,
    seen: Mutex<Vec<HeaderMap>>,
}

async fn start_strict_upstream(status: usize) -> (String, Arc<StrictUpstream>) {
    let upstream = Arc::new(StrictUpstream {
        status: AtomicUsize::new(status),
        strays: AtomicUsize::new(0),
        seen: Mutex::new(Vec::new()),
    });
    async fn answer(upstream: Arc<StrictUpstream>, request: Request<Body>) -> impl IntoResponse {
        let status = upstream.status.load(Ordering::SeqCst) as u16;
        let ours = request.headers().get("authorization").map(|v| v.as_bytes())
            == Some(b"Bearer runtime-token");
        if request.uri().path() == "/elsewhere" {
            upstream.strays.fetch_add(1, Ordering::SeqCst);
            return (StatusCode::OK, HeaderMap::new(), "stray");
        }
        if request.uri().path() != "/health" {
            upstream.seen.lock().await.push(request.headers().clone());
        }
        let mut headers = HeaderMap::new();
        if status == 302 {
            headers.insert("location", "/elsewhere".parse().unwrap());
        }
        let status = if ours {
            StatusCode::from_u16(status).unwrap()
        } else {
            StatusCode::UNAUTHORIZED
        };
        (status, headers, r#"{"model":"upstream-model"}"#)
    }
    let shared = Arc::clone(&upstream);
    let app = Router::new().fallback(move |request| answer(Arc::clone(&shared), request));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), upstream)
}

fn strict_state(provider: Arc<TestProvider>, target_url: &str) -> Arc<AppState> {
    let mut state = completions_only_state(provider, target_url);
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.http_client = upstream_client(true, false, None).unwrap();
    inner.health_client = upstream_client(true, true, None).unwrap();
    inner.ux.strict = true;
    inner.ux.forward_headers = vec!["x-release".parse().unwrap()];
    inner.ux.wake_on_model_metadata = true;
    inner.ux.poll_interval = Duration::from_millis(10);
    inner.ux.upstream_auth = Some("Bearer runtime-token".parse().unwrap());
    state
}

async fn strict_call(state: &Arc<AppState>, method: &str, path: &str) -> (StatusCode, bool) {
    let request = authenticated_request(method, path);
    let response = handle_proxy(State(Arc::clone(state)), request).await;
    let retry = response.headers().contains_key(header::RETRY_AFTER);
    (response.status(), retry)
}

async fn until(state: &Arc<AppState>, label: &str) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while state.lifecycle_label().await.as_str() != label {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("never became {label}"));
}

#[tokio::test]
async fn strict_readiness_needs_an_authenticated_200_without_a_redirect() {
    for (status, expected) in [
        (200, "running"),
        (204, "unready"),
        (302, "unready"),
        (404, "unready"),
        (503, "unready"),
        (401, "unready"),
        (403, "unready"),
    ] {
        let (target_url, upstream) = start_strict_upstream(status).await;
        let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
        let mut state = strict_state(provider, &target_url);
        let lifecycle = state.lifecycle_of_running_vm().await;
        let refused = matches!(lifecycle, LifecycleState::Unready { refused: true });
        *state.lifecycle.lock().await = lifecycle;
        assert_eq!(state.lifecycle_label().await.as_str(), expected, "{status}");
        assert_eq!(refused, matches!(status, 401 | 403), "{status}");
        assert_eq!(upstream.strays.load(Ordering::SeqCst), 0);

        Arc::get_mut(&mut state).unwrap().ux.upstream_auth = Some("Bearer old".parse().unwrap());
        assert!(matches!(
            state.lifecycle_of_running_vm().await,
            LifecycleState::Unready { refused: true }
        ));
    }
}

#[tokio::test]
async fn strict_requests_wait_for_the_start_as_503_and_reach_the_upstream_without_caller_secrets() {
    let (target_url, upstream) = start_strict_upstream(503).await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = strict_state(Arc::clone(&provider), &target_url);
    for (method, path) in [
        ("GET", "/model-metadata"),
        ("POST", "/v1/chat/completions"),
        ("POST", "/v1/completions"),
    ] {
        let expected = (StatusCode::SERVICE_UNAVAILABLE, true);
        assert_eq!(strict_call(&state, method, path).await, expected);
    }
    upstream.status.store(200, Ordering::SeqCst);
    until(&state, "running").await;
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    assert!(upstream.seen.lock().await.is_empty());

    for (method, path) in [
        ("GET", "/model-metadata"),
        ("POST", "/v1/chat/completions"),
        ("GET", "/v1/models"),
    ] {
        let mut request = authenticated_request(method, path);
        for (name, value) in [
            ("authorization", "Bearer caller-secret"),
            ("cookie", "session=caller-secret"),
            ("x-api-key", "caller-secret"),
            ("api-key", "caller-secret"),
            ("cf-access-client-secret", "caller-secret"),
            ("cf-access-jwt-assertion", "caller-secret"),
            ("x-serverlessify-token", "caller-secret"),
            ("proxy-authorization", "caller-secret"),
            ("x-request-id", "request-1"),
            ("x-release", "release-1"),
            ("x-release-other", "caller-secret"),
            ("content-type", "application/json"),
        ] {
            request.headers_mut().insert(name, value.parse().unwrap());
        }
        let response = handle_proxy(State(Arc::clone(&state)), request).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert!(!response.headers().contains_key("x-serverlessify-fallback"));
        let body = axum::body::to_bytes(response.into_body(), 1024).await;
        assert_eq!(&body.unwrap()[..], br#"{"model":"upstream-model"}"#);
        let seen = upstream.seen.lock().await.pop().unwrap();
        let sent = format!("{seen:?}");
        assert!(
            !sent.contains("caller-secret") && !sent.contains("proxy-token"),
            "{sent}"
        );
        assert_eq!(seen["authorization"], "Bearer runtime-token");
        assert_eq!(seen["x-request-id"], "request-1");
        assert_eq!(seen["x-release"], "release-1");
        assert_eq!(seen["content-type"], "application/json");
    }
    let refused = strict_call(&state, "GET", "/v1/models?api_key=caller-secret").await;
    assert_eq!(refused, (StatusCode::BAD_REQUEST, false));
    assert!(upstream.seen.lock().await.is_empty());
}

#[tokio::test]
async fn a_refused_runtime_credential_is_final_for_callers_until_it_works_and_the_vm_still_stops() {
    let final_error = (StatusCode::FAILED_DEPENDENCY, false);
    let (target_url, upstream) = start_strict_upstream(401).await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let mut state = strict_state(Arc::clone(&provider), &target_url);
    Arc::get_mut(&mut state).unwrap().idle_timeout = Duration::from_secs(600);
    strict_call(&state, "GET", "/model-metadata").await;
    until(&state, "unready").await;
    for (method, path) in [
        ("GET", "/model-metadata"),
        ("POST", "/v1/completions"),
        ("GET", "/v1/models"),
    ] {
        assert_eq!(strict_call(&state, method, path).await, final_error);
    }
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);

    upstream.status.store(200, Ordering::SeqCst);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    until(&state, "running").await;
    assert_eq!(
        strict_call(&state, "GET", "/v1/models").await,
        (StatusCode::OK, false)
    );

    upstream.status.store(403, Ordering::SeqCst);
    assert_eq!(strict_call(&state, "GET", "/v1/models").await, final_error);
    until(&state, "unready").await;
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 0);
    state
        .last_activity_epoch
        .store(AppState::now_epoch() - 601, Ordering::Relaxed);
    until(&state, "stopped").await;
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_used_vm_that_is_off_but_still_billed_is_released_before_the_final_error() {
    let (target_url, _) = start_strict_upstream(503).await;
    for (woken, restartable) in [(true, false), (false, false), (true, true)] {
        let mut provider = TestProvider::new(VmState::StoppedAllocated, false, false);
        provider.activation_used = !restartable;
        let provider = Arc::new(provider);
        let state = strict_state(Arc::clone(&provider), &target_url);
        if woken {
            strict_call(&state, "POST", "/v1/completions").await;
        } else {
            *state.lifecycle.lock().await = LifecycleState::Uncertain;
        }
        if restartable {
            tokio::time::sleep(Duration::from_millis(50)).await;
            assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
            continue;
        }
        until(&state, "uncertain").await;
        spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
        until(&state, "stopped").await;
        assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
        assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
        strict_call(&state, "POST", "/v1/completions").await;
        until(&state, "activation_used").await;
    }
}

#[tokio::test]
async fn a_vm_that_appears_after_its_activation_was_used_is_noticed() {
    let (target_url, _) = start_strict_upstream(200).await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.activation_used = true;
    let provider = Arc::new(provider);
    let state = strict_state(Arc::clone(&provider), &target_url);
    *state.lifecycle.lock().await = LifecycleState::Spent;
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(60)).await;
    assert_eq!(state.lifecycle_label().await.as_str(), "activation_used");
    *provider.state.lock().await = VmState::Running;
    until(&state, "running").await;
}

#[tokio::test]
async fn callers_waiting_for_a_slow_model_keep_the_vm_but_a_stop_that_fails_is_checked_again() {
    let (target_url, upstream) = start_strict_upstream(503).await;
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    *provider.stop_state_after_accept.lock().await = VmState::Running;
    let mut state = strict_state(Arc::clone(&provider), &target_url);
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.cold_start_timeout = Duration::from_millis(50);
    let aged = AppState::now_epoch() - 600;
    let age = |state: &Arc<AppState>| state.last_activity_epoch.store(aged, Ordering::Relaxed);
    *state.lifecycle.lock().await = LifecycleState::Unready { refused: false };
    for (path, waiting) in [("/model-metadata", true), ("/v1/models", false)] {
        age(&state);
        strict_call(&state, "GET", path).await;
        let refreshed = state.last_activity_epoch.load(Ordering::Relaxed) > aged;
        assert_eq!(refreshed, waiting, "{path}");
    }
    *state.lifecycle.lock().await = LifecycleState::Uncertain;
    let waiting = (StatusCode::SERVICE_UNAVAILABLE, true);
    assert_eq!(strict_call(&state, "GET", "/model-metadata").await, waiting);

    *state.lifecycle.lock().await = LifecycleState::Running;
    age(&state);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_secs(60));
    until(&state, "stopping").await;
    until(&state, "unready").await;
    assert!(upstream.seen.lock().await.is_empty());
}

#[tokio::test]
async fn a_used_activation_is_a_final_error_and_is_submitted_no_more() {
    let (target_url, _) = start_strict_upstream(200).await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.activation_used = true;
    let provider = Arc::new(provider);
    let state = strict_state(Arc::clone(&provider), &target_url);
    strict_call(&state, "POST", "/v1/completions").await;
    until(&state, "activation_used").await;
    for (method, path) in [
        ("GET", "/model-metadata"),
        ("POST", "/v1/completions"),
        ("GET", "/v1/models"),
    ] {
        assert_eq!(
            strict_call(&state, method, path).await,
            (StatusCode::FAILED_DEPENDENCY, false)
        );
    }
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
}

const WINDOW_PATHS: [(&str, &str); 3] = [
    ("GET", "/model-metadata"),
    ("POST", "/v1/completions"),
    ("GET", "/v1/models"),
];

fn open_window(cutoff_in: u64, start_secs: u64) -> (PathBuf, Arc<Window>) {
    let path = window::tests::temp_file();
    let cutoff = window::now_epoch() + cutoff_in;
    window::open(&path, "w1", "/vm-a", "dep-a", cutoff).unwrap();
    let window = Window {
        path: path.clone(),
        window: "w1".to_owned(),
        vm: "/vm-a".to_owned(),
        operation_id: "dep-a".to_owned(),
        start_secs,
    };
    (path, Arc::new(window))
}

fn window_state(
    provider: &Arc<TestProvider>,
    target_url: &str,
    cutoff_in: u64,
) -> (PathBuf, Arc<AppState>) {
    let (path, window) = open_window(cutoff_in, 0);
    let mut state = strict_state(Arc::clone(provider), target_url);
    let inner = Arc::get_mut(&mut state).unwrap();
    inner.window = Some(window);
    inner.idle_timeout = Duration::from_secs(600);
    (path, state)
}

/// Text completions send one chunk and wait for the release; chat completions never answer.
async fn start_slow_upstream() -> (String, Arc<Notify>) {
    let release = Arc::new(Notify::new());
    let gate = Arc::clone(&release);
    let stream = move || {
        let gate = Arc::clone(&gate);
        let last = futures_util::stream::once(async move {
            gate.notified().await;
            Ok::<_, std::convert::Infallible>("last")
        });
        async { Body::from_stream(futures_util::stream::iter([Ok("first ")]).chain(last)) }
    };
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route("/v1/completions", post(stream))
        .route("/v1/chat/completions", post(std::future::pending::<String>));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    (format!("http://{address}"), release)
}

#[tokio::test]
async fn a_window_that_is_not_open_refuses_every_request_and_starts_nothing() {
    let (target_url, upstream) = start_strict_upstream(200).await;
    let closed: [fn(&mut Record); 5] = [
        |record| record.revoked = true,
        |record| record.cutoff = 1,
        |record| record.stopped_at = Some(1),
        |record| record.operation_id = "dep-b".to_owned(),
        |record| record.cutoff = window::now_epoch(),
    ];
    for lifecycle in [LifecycleState::Stopped, LifecycleState::Running] {
        let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
        let (path, state) = window_state(&provider, &target_url, 600);
        *state.lifecycle.lock().await = lifecycle;
        let refused = (StatusCode::FAILED_DEPENDENCY, false);
        for change in closed {
            let open = std::fs::read(&path).unwrap();
            edit(&path, change);
            for (method, target) in WINDOW_PATHS {
                assert_eq!(strict_call(&state, method, target).await, refused);
            }
            std::fs::write(&path, open).unwrap();
        }
        std::fs::write(&path, "{").unwrap();
        for (method, target) in WINDOW_PATHS {
            assert_eq!(strict_call(&state, method, target).await, refused);
        }
        assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
        assert!(upstream.seen.lock().await.is_empty());
    }
}

#[tokio::test]
async fn too_little_daily_time_or_an_unreadable_budget_starts_nothing() {
    let (target_url, _) = start_strict_upstream(200).await;
    let now = AppState::now_epoch();
    let broken = window::tests::temp_file();
    std::fs::write(&broken, "{").unwrap();
    for (budget, starts) in [
        (DailyBudget::with_used(1.0, 3_541, now), 0),
        (DailyBudget::new(1.0, Some(broken), now), 0),
        (DailyBudget::with_used(1.0, 3_000, now), 1),
    ] {
        let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
        let (_, mut state) = window_state(&provider, &target_url, 600);
        let inner = Arc::get_mut(&mut state).unwrap();
        inner.budget = budget;
        inner.cold_start_timeout = Duration::from_secs(60);
        let (status, _) = strict_call(&state, "POST", "/v1/completions").await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
        until_settled(&state).await;
        assert_eq!(provider.start_calls.load(Ordering::SeqCst), starts);
        let label = state.lifecycle_label().await.as_str();
        assert_eq!(label, if starts == 0 { "stopped" } else { "running" });
    }
}

async fn until_settled(state: &Arc<AppState>) {
    while state.lifecycle_label().await.as_str() == "starting" {
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn an_unresolved_start_is_a_final_error_but_a_known_one_is_worth_retrying() {
    let (target_url, _) = start_strict_upstream(200).await;
    let provider = Arc::new(TestProvider::new(VmState::Unknown, false, false));
    let (path, state) = window_state(&provider, &target_url, 600);
    *state.lifecycle.lock().await = LifecycleState::Uncertain;
    for (start, expected) in [
        (Start::Pending, (StatusCode::FAILED_DEPENDENCY, false)),
        (Start::Accepted, (StatusCode::SERVICE_UNAVAILABLE, true)),
    ] {
        edit(&path, |record| record.start = start);
        assert_eq!(
            strict_call(&state, "POST", "/v1/completions").await,
            expected
        );
    }
    let mut headers = HeaderMap::new();
    headers.insert(
        "x-serverlessify-proxy-token",
        "proxy-token".parse().unwrap(),
    );
    let response = handle_status(State(Arc::clone(&state)), headers).await;
    let body = axum::body::to_bytes(response.into_body(), 4096).await;
    let status: serde_json::Value = serde_json::from_slice(&body.unwrap()).unwrap();
    assert_eq!(status["window"]["operation_id"], "dep-a");
    assert_eq!(status["window"]["start"], "accepted");
}

#[tokio::test]
async fn work_cut_by_the_cutoff_never_looks_complete_and_the_vm_stops() {
    let (target_url, _release) = start_slow_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let (_, state) = window_state(&provider, &target_url, 2);
    *state.lifecycle.lock().await = LifecycleState::Running;
    let unanswered = tokio::spawn({
        let state = Arc::clone(&state);
        async move { strict_call(&state, "POST", "/v1/chat/completions").await }
    });
    let request = authenticated_request("POST", "/v1/completions");
    let streamed = handle_proxy(State(Arc::clone(&state)), request).await;
    assert_eq!(streamed.status(), StatusCode::OK);
    let streamed = tokio::spawn(axum::body::to_bytes(streamed.into_body(), 1024));
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 0);
    assert!(!streamed.is_finished() && !unanswered.is_finished());

    until(&state, "stopped").await;
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
    assert!(streamed.await.unwrap().is_err());
    assert_eq!(
        unanswered.await.unwrap(),
        (StatusCode::FAILED_DEPENDENCY, false)
    );
}

#[tokio::test]
async fn a_body_that_never_pauses_still_ends_with_an_error_at_the_deadline() {
    let endless = futures_util::stream::repeat_with(|| {
        Ok::<_, std::convert::Infallible>(axum::body::Bytes::from_static(b"x"))
    });
    let deadline = tokio::time::Instant::now() + Duration::from_millis(30);
    let chunks: Vec<_> = cut_at(endless, deadline).collect().await;
    assert!(chunks.len() > 1);
    assert!(chunks[..chunks.len() - 1].iter().all(Result::is_ok));
    assert!(chunks.last().unwrap().is_err());

    let short = futures_util::stream::iter([Ok::<_, std::convert::Infallible>(
        axum::body::Bytes::from_static(b"x"),
    )]);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(60);
    let chunks: Vec<_> = cut_at(short, deadline).collect().await;
    assert!(chunks.len() == 1 && chunks[0].is_ok());
}

#[tokio::test]
async fn revoking_lets_accepted_work_finish_and_then_stops_the_vm() {
    let (target_url, release) = start_slow_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let (path, state) = window_state(&provider, &target_url, 600);
    *state.lifecycle.lock().await = LifecycleState::Running;
    let request = authenticated_request("POST", "/v1/completions");
    let accepted = handle_proxy(State(Arc::clone(&state)), request).await;
    window::revoke(&path, "w1").unwrap();
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(80)).await;
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 0);
    assert_eq!(
        strict_call(&state, "POST", "/v1/completions").await,
        (StatusCode::FAILED_DEPENDENCY, false)
    );

    release.notify_one();
    let body = axum::body::to_bytes(accepted.into_body(), 1024).await;
    assert_eq!(&body.unwrap()[..], b"first last");
    until(&state, "stopped").await;
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_start_that_is_not_ready_by_the_cutoff_ends_with_a_stopped_vm() {
    let (target_url, _) = start_strict_upstream(503).await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let (_, mut state) = window_state(&provider, &target_url, 2);
    Arc::get_mut(&mut state).unwrap().cold_start_timeout = Duration::from_secs(60);
    strict_call(&state, "POST", "/v1/completions").await;
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(state.lifecycle_label().await.as_str(), "starting");
    until(&state, "stopped").await;
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_stopped_vm_is_read_again_until_its_receipt_is_saved() {
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let (path, state) = window_state(&provider, "http://127.0.0.1:9", 600);
    edit(&path, |record| record.start = Start::Accepted);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(provider.status_calls.load(Ordering::SeqCst) > 1);
    assert_eq!(state.lifecycle_label().await.as_str(), "stopped");

    edit(&path, |record| record.stopped_at = Some(1));
    tokio::time::sleep(Duration::from_millis(50)).await;
    let settled = provider.status_calls.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), settled);
}

#[tokio::test]
async fn a_proxy_restarted_after_the_cutoff_stops_the_vm_and_serves_nothing() {
    let (target_url, upstream) = start_strict_upstream(200).await;
    let free = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = free.local_addr().unwrap();
    drop(free);
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let (path, window) = open_window(600, 60);
    edit(&path, |record| {
        (record.start, record.cutoff) = (Start::Accepted, window::now_epoch() - 1);
    });
    let config = |daily_state_file| {
        let mut config = test_proxy_config(Arc::clone(&provider), listen);
        config.target_url.clone_from(&target_url);
        config.strict_upstream = true;
        config.wake_on_completions_only = true;
        config.upstream_bearer = Some("runtime-token".to_owned());
        config.proxy_token = Some("proxy-token".to_owned());
        config.window = Some(Arc::clone(&window));
        config.daily_state_file = daily_state_file;
        config
    };
    let error = run_proxy(config(None)).await.unwrap_err();
    assert!(error.to_string().contains("--daily-state-file"), "{error}");
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), 0);
    let config = config(Some(path.with_extension("usage")));
    let proxy = tokio::spawn(async move { run_proxy(config).await.map_err(|e| e.to_string()) });
    tokio::time::timeout(Duration::from_secs(3), provider.stop_started.notified())
        .await
        .unwrap();
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let response = client
        .post(format!("http://{listen}/v1/completions"))
        .header("x-serverlessify-proxy-token", "proxy-token")
        .send()
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FAILED_DEPENDENCY);
    assert!(upstream.seen.lock().await.is_empty());
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
    proxy.abort();
}

#[tokio::test]
async fn strict_mode_refuses_unsafe_settings_before_provider_lookup() {
    type Change = fn(&mut ProxyConfig);
    let changes: [Change; 7] = [
        |config| config.upstream_bearer = None,
        |config| config.upstream_bearer = Some("  ".to_owned()),
        |config| config.proxy_token = None,
        |config| config.proxy_token = Some(" ".to_owned()),
        |config| config.wake_on_completions_only = false,
        |config| config.fallback_url = Some("https://fallback.example".to_owned()),
        |config| config.admin_token = Some("admin".to_owned()),
    ];
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let config = || {
        let mut config = test_proxy_config(Arc::clone(&provider), listener.local_addr().unwrap());
        config.strict_upstream = true;
        config.wake_on_completions_only = true;
        config.upstream_bearer = Some("runtime-token".to_owned());
        config.proxy_token = Some("proxy-token".to_owned());
        config
    };
    for change in changes {
        let mut config = config();
        change(&mut config);
        let error = run_proxy(config).await.unwrap_err();
        assert!(error.to_string().contains("--strict-upstream"), "{error}");
        assert_eq!(provider.status_calls.load(Ordering::SeqCst), 0);
    }
    let error = run_proxy(config()).await.unwrap_err();
    assert!(!error.to_string().contains("--strict-upstream"), "{error}");
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn a_restarted_strict_proxy_does_not_serve_a_running_vm_before_it_is_ready() {
    let (target_url, upstream) = start_strict_upstream(302).await;
    let free = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let listen = free.local_addr().unwrap();
    drop(free);
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let mut config = test_proxy_config(Arc::clone(&provider), listen);
    config.target_url = target_url;
    config.strict_upstream = true;
    config.wake_on_completions_only = true;
    config.upstream_bearer = Some("runtime-token".to_owned());
    config.proxy_token = Some("proxy-token".to_owned());
    let proxy = tokio::spawn(async move { run_proxy(config).await.map_err(|e| e.to_string()) });
    let client = reqwest::Client::builder().no_proxy().build().unwrap();
    let mut answers = 0;
    while answers < 20 {
        let request = client
            .post(format!("http://{listen}/v1/completions"))
            .header("x-serverlessify-proxy-token", "proxy-token");
        if let Ok(response) = request.send().await {
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            assert_eq!(response.headers()[header::RETRY_AFTER], "5");
            answers += 1;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(upstream.strays.load(Ordering::SeqCst), 0);
    assert!(upstream.seen.lock().await.is_empty());
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
    proxy.abort();
}

fn authenticated_request(method: &str, path: &str) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header("x-serverlessify-proxy-token", "proxy-token")
        .body(Body::empty())
        .unwrap()
}

fn completions_only_state(provider: Arc<TestProvider>, target_url: &str) -> Arc<AppState> {
    let mut state = test_state_with_proxy_token(
        provider,
        target_url,
        LifecycleState::Stopped,
        Duration::from_secs(60),
        Duration::from_secs(10),
        None,
        Some("proxy-token"),
    );
    Arc::get_mut(&mut state)
        .unwrap()
        .ux
        .wake_on_completions_only = true;
    state
}

#[tokio::test]
async fn metadata_wake_is_opt_in_and_concurrent_reads_share_one_nonblocking_start() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, true, false));
    let mut state = completions_only_state(Arc::clone(&provider), &target_url);
    let metadata = || authenticated_request("GET", "/model-metadata");
    let aged = AppState::now_epoch() - 600;
    state.last_activity_epoch.store(aged, Ordering::Relaxed);
    let response = handle_proxy(State(Arc::clone(&state)), metadata()).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    assert_eq!(state.last_activity_epoch.load(Ordering::Relaxed), aged);
    assert!(matches!(
        *state.lifecycle.lock().await,
        LifecycleState::Stopped
    ));
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);

    Arc::get_mut(&mut state).unwrap().ux.wake_on_model_metadata = true;
    let read = || handle_proxy(State(Arc::clone(&state)), metadata());
    let (first, second) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(read(), read())
    })
    .await
    .expect("metadata waited for the blocked provider");
    for response in [first, second] {
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(response.headers().get(header::RETRY_AFTER).unwrap(), "5");
    }
    tokio::time::timeout(Duration::from_secs(2), provider.start_started.notified())
        .await
        .expect("metadata did not initiate startup");
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 0);

    let ready = state.ready_notify.notified();
    provider.start_release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), ready)
        .await
        .unwrap();
    let response = read().await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    assert_eq!(&body[..], br#"{"model":"upstream-model"}"#);
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), 1);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    upstream_task.abort();
}

#[tokio::test]
async fn metadata_wake_leaves_unauthorized_and_passive_reads_idle_cold_and_warm() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let mut state = completions_only_state(Arc::clone(&provider), &target_url);
    Arc::get_mut(&mut state).unwrap().ux.wake_on_model_metadata = true;
    let aged = AppState::now_epoch() - 600;
    state.last_activity_epoch.store(aged, Ordering::Relaxed);
    for warm in [false, true] {
        if warm {
            assert!(matches!(
                *state.lifecycle.lock().await,
                LifecycleState::Stopped
            ));
            *state.lifecycle.lock().await = LifecycleState::Running;
            *provider.state.lock().await = VmState::Running;
        }
        let mut wrong = get_request("/model-metadata");
        wrong
            .headers_mut()
            .insert("x-serverlessify-proxy-token", "wrong".parse().unwrap());
        for request in [get_request("/model-metadata"), wrong] {
            let response = handle_proxy(State(Arc::clone(&state)), request).await;
            assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
        }
        let (status, _) = authenticated_request("GET", "/_serverlessify/status").into_parts();
        let response = handle_status(State(Arc::clone(&state)), status.headers).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(state.last_activity_epoch.load(Ordering::Relaxed), aged);

        for (method, path) in [
            ("GET", "/health"),
            ("GET", "/v1/models"),
            ("GET", "/model-metadata/"),
            ("GET", "/v1/model-metadata"),
            ("GET", "/model-metadata-extra"),
            ("HEAD", "/model-metadata"),
            ("POST", "/model-metadata"),
        ] {
            let request = authenticated_request(method, path);
            let response = handle_proxy(State(Arc::clone(&state)), request).await;
            if !warm {
                assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
                assert!(!response.headers().contains_key(header::RETRY_AFTER));
            }
            assert_eq!(state.idle_stop_blockers.load(Ordering::SeqCst), 0);
            drop(response);
            assert_eq!(
                state.last_activity_epoch.load(Ordering::Relaxed),
                aged,
                "{method} {path}"
            );
        }
        assert_eq!(provider.status_calls.load(Ordering::SeqCst), 0);
        assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
    }
    let request = authenticated_request("GET", "/model-metadata");
    let response = handle_proxy(State(Arc::clone(&state)), request).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(state.idle_stop_blockers.load(Ordering::SeqCst), 1);
    drop(response);
    assert!(state.last_activity_epoch.load(Ordering::Relaxed) > aged);
    upstream_task.abort();
}

#[tokio::test]
async fn concurrent_requests_share_one_cold_start() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, true, false));
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Stopped,
        Duration::from_secs(60),
        Duration::from_secs(2),
        None,
    );
    let mut requests = (0..12)
        .map(|_| {
            let state = Arc::clone(&state);
            tokio::spawn(async move { handle_proxy(State(state), get_request("/")).await.status() })
        })
        .collect::<Vec<_>>();

    tokio::time::timeout(Duration::from_secs(2), provider.start_started.notified())
        .await
        .unwrap();
    for request in &mut requests {
        assert!(
            tokio::time::timeout(Duration::from_millis(20), request)
                .await
                .is_err(),
            "request completed before VM start finished"
        );
    }
    provider.start_release.notify_one();

    for request in requests {
        let status = tokio::time::timeout(Duration::from_secs(2), request)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(status, StatusCode::OK);
    }
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    upstream_task.abort();
}

#[tokio::test]
async fn unknown_or_stopping_vm_never_triggers_start() {
    for vm_state in [VmState::Unknown, VmState::Stopping] {
        let provider = Arc::new(TestProvider::new(vm_state, false, false));
        let state = test_state(
            Arc::clone(&provider),
            "http://127.0.0.1:1",
            LifecycleState::Stopped,
            Duration::from_secs(60),
            Duration::ZERO,
            None,
        );
        let response = handle_proxy(State(Arc::clone(&state)), get_request("/"))
            .await
            .into_response();

        assert_eq!(
            response.status(),
            StatusCode::SERVICE_UNAVAILABLE,
            "{vm_state:?}"
        );
        assert_eq!(
            provider.start_calls.load(Ordering::SeqCst),
            0,
            "{vm_state:?}"
        );
        assert!(matches!(
            &*state.lifecycle.lock().await,
            LifecycleState::Uncertain
        ));
    }
}
#[tokio::test]
async fn cancelled_start_leader_does_not_strand_waiters() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, true, false));
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Stopped,
        Duration::from_secs(60),
        Duration::from_secs(2),
        None,
    );
    let leader = tokio::spawn(handle_proxy(State(Arc::clone(&state)), get_request("/")));

    tokio::time::timeout(Duration::from_secs(2), provider.start_started.notified())
        .await
        .unwrap();
    leader.abort();
    let Err(error) = leader.await else {
        panic!("cancelled leader completed");
    };
    assert!(error.is_cancelled());
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);

    let mut waiter = Box::pin(handle_proxy(State(Arc::clone(&state)), get_request("/")));
    assert!(
        tokio::time::timeout(Duration::from_millis(100), &mut waiter)
            .await
            .is_err(),
        "waiter completed before VM start finished"
    );

    provider.start_release.notify_one();
    let response = tokio::time::timeout(Duration::from_secs(2), waiter)
        .await
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Running
    ));
    upstream_task.abort();
}

#[tokio::test]
async fn upstream_failure_does_not_overwrite_cold_start() {
    let slow_started = Arc::new(Notify::new());
    let slow_release = Arc::new(Notify::new());
    let (target_url, upstream_task) =
        start_upstream_with_disconnect(Arc::clone(&slow_started), Arc::clone(&slow_release)).await;
    let provider = Arc::new(TestProvider::new(VmState::Running, true, false));
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(2),
        None,
    );
    let slow_request = tokio::spawn(handle_proxy(
        State(Arc::clone(&state)),
        get_request("/slow"),
    ));

    tokio::time::timeout(Duration::from_secs(2), slow_started.notified())
        .await
        .unwrap();
    *provider.state.lock().await = VmState::Stopped;
    *state.lifecycle.lock().await = LifecycleState::Stopped;

    let wake_request = tokio::spawn(handle_proxy(State(Arc::clone(&state)), get_request("/")));
    tokio::time::timeout(Duration::from_secs(2), provider.start_started.notified())
        .await
        .unwrap();

    slow_release.notify_one();
    let failure = tokio::time::timeout(Duration::from_secs(2), slow_request)
        .await
        .unwrap()
        .unwrap()
        .into_response();
    assert_eq!(failure.status(), StatusCode::BAD_GATEWAY);
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Starting(_)
    ));
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);

    provider.start_release.notify_one();
    let response = tokio::time::timeout(Duration::from_secs(2), wake_request)
        .await
        .unwrap()
        .unwrap();

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Running
    ));
    upstream_task.abort();
}
#[tokio::test]
async fn uncertain_state_reconciles_while_a_request_is_in_flight() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, false));
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Uncertain,
        Duration::from_secs(60),
        Duration::from_secs(1),
        None,
    );
    let guard = super::InFlightGuard::new(Arc::clone(&state), true);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    tokio::time::timeout(Duration::from_millis(200), async {
        while provider.status_calls.load(Ordering::SeqCst) == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    })
    .await
    .expect("uncertain state was not reconciled");
    assert!(matches!(
        &*state.lifecycle.lock().await,
        LifecycleState::Running
    ));

    drop(guard);
}

#[tokio::test]
async fn cold_start_timeout_bounds_provider_status_check() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    *provider.status_delay.lock().await = Duration::from_secs(1);
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Stopped,
        Duration::from_secs(60),
        Duration::from_millis(50),
        None,
    );

    let response = tokio::time::timeout(
        Duration::from_millis(200),
        handle_proxy(State(Arc::clone(&state)), get_request("/")),
    )
    .await
    .expect("cold start exceeded its configured timeout");

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
    upstream_task.abort();
}
#[test]
fn non_loopback_listener_requires_proxy_auth() {
    let public = "0.0.0.0:8080".parse().unwrap();
    let loopback = "127.0.0.1:8080".parse().unwrap();

    assert!(super::validate_proxy_listener(public, None).is_err());
    assert!(super::validate_proxy_listener(public, Some("proxy-token")).is_ok());
    assert!(super::validate_proxy_listener(loopback, None).is_ok());
}

#[tokio::test]
async fn unauthenticated_proxy_request_does_not_wake_vm() {
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = test_state_with_proxy_token(
        Arc::clone(&provider),
        "http://127.0.0.1:1",
        LifecycleState::Stopped,
        Duration::from_secs(60),
        Duration::from_secs(1),
        None,
        Some("proxy-token"),
    );
    let request = Request::builder()
        .uri("/")
        .header("x-serverlessify-proxy-token", "wrong-token")
        .body(Body::empty())
        .unwrap();

    let response = handle_proxy(State(Arc::clone(&state)), request).await;

    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
    assert_eq!(state.in_flight.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn proxy_token_is_not_forwarded_upstream() {
    let app = Router::new()
        .route("/health", get(|| async { "ok" }))
        .route(
            "/",
            get(|headers: HeaderMap| async move {
                if headers.contains_key("x-serverlessify-proxy-token") {
                    "leaked"
                } else {
                    "clean"
                }
            }),
        );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let target_url = format!("http://{}", listener.local_addr().unwrap());
    let upstream_task = tokio::spawn(async move {
        axum::serve(listener, app).await.unwrap();
    });
    let state = test_state_with_proxy_token(
        Arc::new(TestProvider::new(VmState::Running, false, false)),
        &target_url,
        LifecycleState::Running,
        Duration::from_secs(60),
        Duration::from_secs(1),
        None,
        Some("proxy-token"),
    );
    let request = Request::builder()
        .uri("/")
        .header("x-serverlessify-proxy-token", "proxy-token")
        .body(Body::empty())
        .unwrap();

    let response = handle_proxy(State(state), request).await;
    let body = response
        .into_body()
        .into_data_stream()
        .next()
        .await
        .unwrap()
        .unwrap();

    assert_eq!(body.as_ref(), b"clean");
    upstream_task.abort();
}

#[test]
fn initial_provider_states_are_conservative() {
    assert!(matches!(
        super::lifecycle_for_initial_status(&Ok(VmState::Running)),
        LifecycleState::Running
    ));
    assert!(matches!(
        super::lifecycle_for_initial_status(&Ok(VmState::Stopped)),
        LifecycleState::Stopped
    ));
    assert!(matches!(
        super::lifecycle_for_initial_status(&Ok(VmState::StoppedAllocated)),
        LifecycleState::Stopped
    ));
    for status in [VmState::Starting, VmState::Stopping, VmState::Unknown] {
        assert!(matches!(
            super::lifecycle_for_initial_status(&Ok(status)),
            LifecycleState::Uncertain
        ));
    }
    let unavailable = Err(CloudError::Auth("unavailable".into()));
    assert!(matches!(
        super::lifecycle_for_initial_status(&unavailable),
        LifecycleState::Uncertain
    ));
}

#[tokio::test]
async fn stopped_allocated_vm_starts_before_forwarding() {
    let (target_url, upstream_task) = start_upstream().await;
    let provider = Arc::new(TestProvider::new(VmState::StoppedAllocated, false, false));
    let state = test_state(
        Arc::clone(&provider),
        &target_url,
        LifecycleState::Stopped,
        Duration::from_secs(60),
        Duration::from_secs(1),
        None,
    );

    let response = handle_proxy(State(state), get_request("/")).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 1);
    upstream_task.abort();
}

#[test]
fn a_forwarded_header_is_never_a_credential_or_available_outside_strict_mode() {
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let mut cfg = test_proxy_config(provider, "127.0.0.1:0".parse().unwrap());
    cfg.forward_headers = vec!["X-Release".to_owned()];
    assert!(forwarded(&cfg).is_err());
    cfg.strict_upstream = true;
    assert_eq!(forwarded(&cfg).unwrap(), ["x-release"]);
    for name in [
        "Authorization",
        "cookie",
        "Proxy-Authorization",
        "Connection",
        "host",
        "X-Serverlessify-Proxy-Token",
        "not a header",
        "",
    ] {
        cfg.forward_headers = vec!["x-release".to_owned(), name.to_owned()];
        assert!(forwarded(&cfg).is_err(), "{name}");
    }
}

#[tokio::test]
async fn unusable_tls_settings_stop_the_proxy_before_it_asks_the_provider() {
    let missing = std::path::PathBuf::from("/nonexistent/tls.pem");
    for (change, expected) in [
        (
            (|cfg: &mut ProxyConfig, file| cfg.upstream_ca = Some(file))
                as fn(&mut ProxyConfig, std::path::PathBuf),
            "requires an https:// target",
        ),
        (
            |cfg, file| cfg.tls = Some((file.clone(), file)),
            "/nonexistent/tls.pem",
        ),
    ] {
        let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
        let mut cfg = test_proxy_config(provider, "127.0.0.1:0".parse().unwrap());
        cfg.target_url = "http://127.0.0.1:9".to_owned();
        change(&mut cfg, missing.clone());
        let error = run_proxy(cfg).await.unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }
}

fn test_proxy_config(provider: Arc<TestProvider>, listen: std::net::SocketAddr) -> ProxyConfig {
    ProxyConfig {
        tls: None,
        upstream_ca: None,
        listen,
        target_url: "http://127.0.0.1:8000".to_owned(),
        health_path: "/health".to_owned(),
        idle_timeout_secs: 60,
        cold_start_timeout_secs: 60,
        admin_token: None,
        proxy_token: None,
        proxy_token_header: HeaderName::from_static("x-serverlessify-proxy-token"),
        upstream_bearer: None,
        status_interval_secs: 10,
        wake_on_completions_only: false,
        wake_on_model_metadata: false,
        strict_upstream: false,
        forward_headers: Vec::new(),
        daily_limit_hours: 2.0,
        daily_state_file: None,
        fallback_url: None,
        fallback_bearer: None,
        fallback_model: None,
        fallback_keepalive_secs: 0,
        fallback_keepalive_idle_secs: 900,
        provider,
        window: None,
    }
}

#[tokio::test]
async fn metadata_wake_requires_completions_only_and_nonblank_token_before_provider_lookup() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    for (completions_only, token) in [
        (false, Some("proxy-token")),
        (true, None),
        (true, Some("")),
        (true, Some("  ")),
    ] {
        let mut config = test_proxy_config(Arc::clone(&provider), listener.local_addr().unwrap());
        config.wake_on_completions_only = completions_only;
        config.wake_on_model_metadata = true;
        config.proxy_token = token.map(str::to_owned);
        let error = run_proxy(config).await.unwrap_err();
        assert_eq!(
            error.downcast_ref::<std::io::Error>().unwrap().kind(),
            std::io::ErrorKind::InvalidInput
        );
        assert_eq!(provider.status_calls.load(Ordering::SeqCst), 0);
    }
}

#[tokio::test]
async fn invalid_target_url_is_rejected_before_provider_lookup() {
    let occupied_listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let listen = occupied_listener.local_addr().unwrap();
    let mut config = test_proxy_config(Arc::clone(&provider), listen);
    config.target_url = "203.0.113.10:8000".to_owned();
    let result = run_proxy(config).await;

    assert!(result.is_err());
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), 0);
}

fn state_with_budget(
    provider: Arc<TestProvider>,
    lifecycle: LifecycleState,
    used_secs: u64,
) -> Arc<AppState> {
    let mut state = test_state(
        provider,
        "http://127.0.0.1:9",
        lifecycle,
        Duration::from_secs(3600),
        Duration::from_secs(2),
        None,
    );
    Arc::get_mut(&mut state).unwrap().budget =
        DailyBudget::with_used(2.0, used_secs, AppState::now_epoch());
    state
}

#[tokio::test]
async fn metadata_wake_preserves_daily_limit_refusal_without_suggesting_startup() {
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let mut state = state_with_budget(Arc::clone(&provider), LifecycleState::Stopped, 7_200);
    let config = Arc::get_mut(&mut state).unwrap();
    config.proxy_token = Some("proxy-token".to_owned());
    config.ux.wake_on_completions_only = true;
    config.ux.wake_on_model_metadata = true;
    let request = authenticated_request("GET", "/model-metadata");
    let response = handle_proxy(State(state), request).await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert!(!response.headers().contains_key(header::RETRY_AFTER));
    let body = axum::body::to_bytes(response.into_body(), 1024)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("Daily VM limit"));
    assert_eq!(provider.status_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn exhausted_daily_budget_refuses_cold_start_without_touching_the_provider() {
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = state_with_budget(Arc::clone(&provider), LifecycleState::Stopped, 7_200);

    let response = handle_proxy(State(Arc::clone(&state)), get_request("/")).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    assert!(String::from_utf8_lossy(&body).contains("Daily VM limit of 2h00m"));
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn exhausted_daily_budget_stops_a_running_vm_even_with_requests_in_flight() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    let state = state_with_budget(Arc::clone(&provider), LifecycleState::Running, 7_200);
    state.touch_activity();
    let _guard = super::InFlightGuard::new(Arc::clone(&state), true);
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    tokio::time::timeout(Duration::from_secs(2), provider.stop_started.notified())
        .await
        .expect("watcher must stop the VM once the daily limit is reached");

    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn running_vm_with_budget_left_is_not_stopped_by_the_limit() {
    let provider = Arc::new(TestProvider::new(VmState::Running, false, true));
    let state = state_with_budget(Arc::clone(&provider), LifecycleState::Running, 7_000);
    state.touch_activity();
    spawn_idle_watcher(Arc::clone(&state), Duration::from_millis(10));

    tokio::time::sleep(Duration::from_millis(100)).await;

    assert_eq!(provider.stop_calls.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn status_reports_daily_usage() {
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = state_with_budget(provider, LifecycleState::Stopped, 1_800);

    let mut headers = HeaderMap::new();
    headers.insert("host", "127.0.0.1".parse().unwrap());
    let response = handle_status(State(state), headers).await;

    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["daily_limit_secs"], 7_200);
    assert_eq!(json["daily_used_secs"], 1_800);
    assert_eq!(json["daily_remaining_secs"], 5_400);
}

#[tokio::test]
async fn out_of_stock_start_leaves_vm_stopped_and_says_so() {
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let provider = Arc::new(provider);
    let state = test_state(
        Arc::clone(&provider),
        "http://127.0.0.1:9",
        LifecycleState::Stopped,
        Duration::from_secs(3600),
        Duration::from_secs(2),
        None,
    );

    for _ in 0..2 {
        let response = handle_proxy(State(Arc::clone(&state)), get_request("/")).await;
        assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
        let body = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let text = String::from_utf8_lossy(&body);
        assert!(text.contains("VM out of stock"), "{text}");
        assert!(matches!(
            &*state.lifecycle.lock().await,
            LifecycleState::Stopped
        ));
    }
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 2);
}

async fn start_echo_fallback() -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().fallback(any(
        |headers: HeaderMap, body: axum::body::Bytes| async move {
            let auth = headers
                .get("authorization")
                .and_then(|v| v.to_str().ok())
                .unwrap_or("")
                .to_owned();
            Json(serde_json::json!({
                "auth": auth,
                "body": String::from_utf8_lossy(&body),
            }))
        },
    ));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }),
    )
}

async fn start_sse_fallback() -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().fallback(any(|_: HeaderMap, _: axum::body::Bytes| async {
        axum::http::Response::builder()
            .header("content-type", "text/event-stream")
            .body(Body::from(
                "data: {\"choices\":[{\"delta\":{\"content\":\"OK\"}}]}\n\ndata: [DONE]\n\n",
            ))
            .unwrap()
    }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }),
    )
}

fn fallback_state(
    provider: Arc<TestProvider>,
    fallback_url: &str,
    used_secs: u64,
) -> Arc<AppState> {
    fallback_chain_state(provider, &[fallback_url], used_secs)
}

fn fallback_chain_state(
    provider: Arc<TestProvider>,
    fallback_urls: &[&str],
    used_secs: u64,
) -> Arc<AppState> {
    let mut state = state_with_budget(provider, LifecycleState::Stopped, used_secs);
    Arc::get_mut(&mut state).unwrap().ux.fallbacks = fallback_urls
        .iter()
        .map(|url| super::Fallback {
            url: (*url).to_owned(),
            auth: Some("Bearer fallback-key".parse().unwrap()),
            model: Some("fallback-model".to_owned()),
            redirect_delay: Duration::from_millis(1),
            last_used: AtomicU64::new(0),
        })
        .collect();
    state
}

fn chat_request(body: &str) -> Request<Body> {
    Request::builder()
        .method("POST")
        .uri("/v1/chat/completions")
        .header("host", "127.0.0.1")
        .header("authorization", "Bearer client-key")
        .header("content-type", "application/json")
        .body(Body::from(body.to_owned()))
        .unwrap()
}

async fn start_redirect_fallback() -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new()
        .route(
            "/attempt",
            get(|| async {
                axum::http::Response::builder()
                    .status(StatusCode::SEE_OTHER)
                    .header(header::LOCATION, "/ready")
                    .body(Body::empty())
                    .unwrap()
            }),
        )
        .route(
            "/ready",
            get(|| async { Json(serde_json::json!({"answer":"after-redirect"})) }),
        )
        .fallback(post(|| async {
            axum::http::Response::builder()
                .status(StatusCode::SEE_OTHER)
                .header(header::LOCATION, "/attempt")
                .body(Body::empty())
                .unwrap()
        }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }),
    )
}

#[tokio::test]
async fn out_of_stock_follows_redirecting_modal_style_fallback_to_ready_response() {
    let (fallback_url, task) = start_redirect_fallback().await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let mut state = state_with_budget(Arc::new(provider), LifecycleState::Stopped, 0);
    Arc::get_mut(&mut state).unwrap().ux.fallbacks = vec![super::Fallback {
        url: fallback_url,
        auth: None,
        model: Some("qwen4-35b".to_owned()),
        redirect_delay: Duration::from_millis(1),
        last_used: AtomicU64::new(0),
    }];

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(json["answer"], "after-redirect");
    task.abort();
}
#[tokio::test]
async fn exhausted_budget_uncertain_state_uses_fallback_with_marker() {
    let (fallback_url, task) = start_echo_fallback().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = fallback_state(provider, &fallback_url, 7_200);
    *state.lifecycle.lock().await = LifecycleState::Uncertain;

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-serverlessify-fallback"], "1");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("Bearer fallback-key"), "{text}");
    assert!(text.contains("fallback-model"), "{text}");
    task.abort();
}

#[tokio::test]
async fn exhausted_budget_uncertain_state_streams_status_then_answer() {
    let (fallback_url, task) = start_sse_fallback().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = fallback_state(provider, &fallback_url, 7_200);
    *state.lifecycle.lock().await = LifecycleState::Uncertain;

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","stream":true,"messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("Answering from the fallback model"), "{text}");
    assert!(text.contains("OK"), "{text}");
    task.abort();
}

#[tokio::test]
async fn out_of_stock_completion_is_answered_by_the_fallback_with_its_own_credentials() {
    let (fallback_url, task) = start_echo_fallback().await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = fallback_state(Arc::new(provider), &fallback_url, 0);

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-serverlessify-fallback"], "1");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let echoed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(echoed["auth"], "Bearer fallback-key");
    let sent: serde_json::Value = serde_json::from_str(echoed["body"].as_str().unwrap()).unwrap();
    assert_eq!(sent["model"], "fallback-model");
    task.abort();
}

#[tokio::test]
async fn daily_limit_completion_is_answered_by_the_fallback_and_the_vm_stays_off() {
    let (fallback_url, task) = start_echo_fallback().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = fallback_state(Arc::clone(&provider), &fallback_url, 7_200);

    let response = handle_proxy(State(state), chat_request(r#"{"model":"x"}"#)).await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(provider.start_calls.load(Ordering::SeqCst), 0);
    task.abort();
}

#[tokio::test]
async fn streaming_completion_falls_back_with_a_status_note_then_the_answer() {
    let (fallback_url, task) = start_echo_fallback().await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = fallback_state(Arc::new(provider), &fallback_url, 0);

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","stream":true,"messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let text = String::from_utf8_lossy(&body);
    assert!(text.contains("Answering from the fallback model"), "{text}");
    assert!(text.contains("Bearer fallback-key"), "{text}");
    task.abort();
}

#[tokio::test]
async fn without_a_fallback_out_of_stock_still_reports_the_outage() {
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = state_with_budget(Arc::new(provider), LifecycleState::Stopped, 0);

    let response = handle_proxy(State(state), chat_request(r#"{"model":"x"}"#)).await;

    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

async fn start_status_fallback(
    status: StatusCode,
    body: &'static str,
) -> (String, tokio::task::JoinHandle<()>) {
    let app = Router::new().fallback(any(move || async move { (status, body).into_response() }));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }),
    )
}

#[tokio::test]
async fn fallback_chain_advances_past_a_failing_upstream_to_the_next() {
    let (bad_url, bad_task) =
        start_status_fallback(StatusCode::PAYMENT_REQUIRED, "spend capped").await;
    let (good_url, good_task) = start_echo_fallback().await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = fallback_chain_state(Arc::new(provider), &[&bad_url, &good_url], 0);

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-serverlessify-fallback"], "1");
    assert_eq!(response.headers()["x-serverlessify-fallback-index"], "1");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let echoed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(echoed["auth"], "Bearer fallback-key");
    bad_task.abort();
    good_task.abort();
}

#[tokio::test]
async fn fallback_chain_uses_the_first_successful_upstream() {
    let (first_url, first_task) = start_echo_fallback().await;
    let (second_url, second_task) =
        start_status_fallback(StatusCode::OK, r#"{"auth":"should-not-see"}"#).await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = fallback_chain_state(Arc::new(provider), &[&first_url, &second_url], 0);

    let response = handle_proxy(
        State(state),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-serverlessify-fallback-index"], "0");
    let body = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let echoed: serde_json::Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(echoed["auth"], "Bearer fallback-key");
    first_task.abort();
    second_task.abort();
}

#[test]
fn split_fallback_urls_keeps_order_and_drops_blanks() {
    assert_eq!(
        super::split_fallback_urls(Some(" https://a , ,https://b ")),
        vec!["https://a".to_owned(), "https://b".to_owned()]
    );
    assert!(super::split_fallback_urls(None).is_empty());
}

#[test]
fn keepalive_window_follows_the_last_use() {
    let idle = Duration::from_secs(900);
    assert!(!super::keepalive_due(0, 1_000, idle));
    assert!(super::keepalive_due(1_000, 1_000, idle));
    assert!(super::keepalive_due(1_000, 1_899, idle));
    assert!(!super::keepalive_due(1_000, 1_900, idle));
    // Clock skew must not cut a warm fallback off early.
    assert!(super::keepalive_due(1_000, 999, idle));
}

async fn start_health_counter() -> (String, Arc<AtomicUsize>, tokio::task::JoinHandle<()>) {
    let hits = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&hits);
    let app = Router::new().route(
        "/health",
        get(move || {
            let counter = Arc::clone(&counter);
            async move {
                counter.fetch_add(1, Ordering::SeqCst);
                "ok"
            }
        }),
    );
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!("http://{}", listener.local_addr().unwrap());
    (
        url,
        hits,
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        }),
    )
}

#[tokio::test]
async fn keepalive_pings_a_used_fallback_until_the_idle_window_lapses() {
    let (url, hits, task) = start_health_counter().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let mut state = fallback_chain_state(provider, &[&url], 0);
    {
        let state = Arc::get_mut(&mut state).unwrap();
        state.fallback_keepalive_idle = Duration::from_secs(2);
        state.ux.fallbacks[0]
            .last_used
            .store(AppState::now_epoch(), Ordering::SeqCst);
    }
    super::spawn_fallback_keepalive(Arc::clone(&state), Duration::from_millis(50));

    tokio::time::sleep(Duration::from_millis(300)).await;
    let while_warm = hits.load(Ordering::SeqCst);
    assert!(while_warm > 0, "expected keep-alive pings while warm");

    tokio::time::sleep(Duration::from_millis(3_000)).await;
    let settled = hits.load(Ordering::SeqCst);
    tokio::time::sleep(Duration::from_millis(400)).await;
    let after_idle = hits.load(Ordering::SeqCst);
    assert!(
        after_idle <= settled + 1,
        "pings must stop once idle: {settled} -> {after_idle}"
    );
    task.abort();
}

#[tokio::test]
async fn keepalive_never_pings_an_unused_fallback() {
    let (url, hits, task) = start_health_counter().await;
    let provider = Arc::new(TestProvider::new(VmState::Stopped, false, false));
    let state = fallback_chain_state(provider, &[&url], 0);
    super::spawn_fallback_keepalive(Arc::clone(&state), Duration::from_millis(20));

    tokio::time::sleep(Duration::from_millis(200)).await;
    assert_eq!(hits.load(Ordering::SeqCst), 0);
    task.abort();
}

#[tokio::test]
async fn served_fallback_arms_keepalive() {
    let (fallback_url, task) = start_echo_fallback().await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = fallback_chain_state(Arc::new(provider), &[&fallback_url], 0);

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::OK);
    assert_ne!(state.ux.fallbacks[0].last_used.load(Ordering::SeqCst), 0);
    task.abort();
}

#[tokio::test]
async fn failed_fallback_is_not_kept_warm() {
    let (fallback_url, task) =
        start_status_fallback(StatusCode::INTERNAL_SERVER_ERROR, "boom").await;
    let mut provider = TestProvider::new(VmState::Stopped, false, false);
    provider.out_of_stock = true;
    let state = fallback_chain_state(Arc::new(provider), &[&fallback_url], 0);

    let response = handle_proxy(
        State(Arc::clone(&state)),
        chat_request(r#"{"model":"qwen4-35b","messages":[]}"#),
    )
    .await;

    assert_eq!(response.status(), StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(
        state.ux.fallbacks[0].last_used.load(Ordering::SeqCst),
        0,
        "a 5xx fallback must not start keep-alive pings"
    );
    task.abort();
}
