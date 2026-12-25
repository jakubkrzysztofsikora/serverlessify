use axum::{
    body::{to_bytes, Body, Bytes},
    extract::{Request, State},
    http::{header, request::Parts, HeaderMap, HeaderName, HeaderValue, Method, StatusCode},
    response::{IntoResponse, Response},
    routing::{any, get, post},
    Json, Router,
};
use futures_util::StreamExt;
use serde::{Deserialize, Serialize};
use std::{
    net::{IpAddr, SocketAddr},
    path::PathBuf,
    sync::{
        atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
        Arc, Mutex as StdMutex, MutexGuard,
    },
    time::{Duration, Instant},
};
use tokio::sync::{mpsc, watch, Mutex, Notify, RwLock};
use tracing::{debug, error, info, warn};

use crate::budget::{DailyBudget, LIMIT_REFUSAL_PREFIX};
use crate::cloud::{CloudError, CloudProvider, VmState};
use crate::window::{
    now_epoch, Start, Window, ACTIVATION_USED_MESSAGE, START_UNRESOLVED_MESSAGE,
    WINDOW_CLOSED_MESSAGE, WINDOW_UNREADABLE_MESSAGE,
};

mod progress;
mod sse;
use progress::{ColdStartPhase, ColdStartProgress, LifecycleLabel, StatusTracker};

pub struct ProxyConfig {
    pub listen: SocketAddr,
    /// Certificate and key files; without them the proxy speaks plain HTTP
    pub tls: Option<(PathBuf, PathBuf)>,
    pub target_url: String,
    pub upstream_ca: Option<PathBuf>,
    pub health_path: String,
    pub idle_timeout_secs: u64,
    pub cold_start_timeout_secs: u64,
    pub admin_token: Option<String>,
    pub proxy_token: Option<String>,
    pub proxy_token_header: HeaderName,
    pub upstream_bearer: Option<String>,
    pub status_interval_secs: u64,
    pub wake_on_completions_only: bool,
    pub wake_on_model_metadata: bool,
    pub strict_upstream: bool,
    pub forward_headers: Vec<String>,
    pub daily_limit_hours: f64,
    pub daily_state_file: Option<PathBuf>,
    pub fallback_url: Option<String>,
    pub fallback_bearer: Option<String>,
    pub fallback_model: Option<String>,
    /// Seconds between keep-alive pings to recently used fallbacks; 0 disables them.
    pub fallback_keepalive_secs: u64,
    /// Seconds a fallback stays keep-alive after its last client request.
    pub fallback_keepalive_idle_secs: u64,
    pub provider: Arc<dyn CloudProvider>,
    /// Limits a one-time VM to one start and one cutoff.
    pub window: Option<Arc<Window>>,
}

enum LifecycleState {
    Running,
    /// The VM is on, but strict readiness has not passed. `refused`: it rejected our credential.
    Unready {
        refused: bool,
    },
    Starting(watch::Receiver<Option<Result<(), String>>>),
    Stopping,
    Uncertain,
    Stopped,
    /// The VM is confirmed off and its one-time deployment is used up.
    Spent,
}

struct AppState {
    provider: Arc<dyn CloudProvider>,
    target_url: RwLock<String>,
    health_path: String,
    idle_timeout: Duration,
    cold_start_timeout: Duration,
    admin_token: Option<String>,
    proxy_token: Option<String>,
    proxy_token_header: HeaderName,
    http_client: reqwest::Client,
    health_client: reqwest::Client,
    in_flight: AtomicUsize,
    idle_stop_blockers: AtomicUsize,
    last_activity_epoch: AtomicU64,
    lifecycle: Mutex<LifecycleState>,
    ready_notify: Notify,
    ux: ColdStartUx,
    budget: DailyBudget,
    /// How long a used fallback keeps receiving keep-alive pings.
    fallback_keepalive_idle: Duration,
    window: Option<Arc<Window>>,
}

struct Fallback {
    url: String,
    auth: Option<HeaderValue>,
    model: Option<String>,
    redirect_delay: Duration,
    /// Last epoch second this fallback served a response (0 = never).
    last_used: AtomicU64,
}

struct ColdStartUx {
    upstream_auth: Option<HeaderValue>,
    status_interval: Duration,
    poll_interval: Duration,
    wake_on_completions_only: bool,
    wake_on_model_metadata: bool,
    strict: bool,
    /// Named by the operator, on top of `STRICT_REQUEST_HEADERS`
    forward_headers: Vec<header::HeaderName>,
    /// Ordered fallbacks tried left-to-right until one succeeds.
    fallbacks: Vec<Fallback>,
    progress: StdMutex<ColdStartProgress>,
}

impl Default for ColdStartUx {
    fn default() -> Self {
        Self {
            upstream_auth: None,
            status_interval: Duration::from_secs(10),
            poll_interval: Duration::from_secs(2),
            wake_on_completions_only: false,
            wake_on_model_metadata: false,
            strict: false,
            forward_headers: Vec::new(),
            fallbacks: Vec::new(),
            progress: StdMutex::new(ColdStartProgress::default()),
        }
    }
}

struct FallbackAttempt {
    index: usize,
    result: Result<reqwest::Response, reqwest::Error>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Probe {
    Healthy,
    ServiceStarting,
    VmUnreachable,
    Refused,
}

const UPSTREAM_REFUSED_MESSAGE: &str = "The upstream refused the proxy's credential";
const VM_STARTING_MESSAGE: &str = "The VM is starting.";
const STRICT_REQUEST_HEADERS: [&str; 7] = [
    "accept",
    "accept-encoding",
    "content-length",
    "content-type",
    "traceparent",
    "tracestate",
    "x-request-id",
];
fn url_ip(url: &reqwest::Url) -> Option<IpAddr> {
    let host = url.host_str()?;
    let host = host
        .strip_prefix('[')
        .and_then(|host| host.strip_suffix(']'))
        .unwrap_or(host);
    host.parse().ok()
}

fn is_connection_refused(error: &(dyn std::error::Error + 'static)) -> bool {
    let mut source = Some(error);
    while let Some(current) = source {
        if current
            .downcast_ref::<std::io::Error>()
            .is_some_and(|io| io.kind() == std::io::ErrorKind::ConnectionRefused)
        {
            return true;
        }
        source = current.source();
    }
    false
}

/// The certificate library's error is wrapped several times and shows only in the debug text.
pub(crate) fn is_certificate_refused(error: &reqwest::Error) -> bool {
    format!("{error:?}").contains("InvalidCertificate")
}

/// A refused connection means the host answered, so only the service is missing; any other connect
/// failure means nothing is answering yet. Connected-then-closed or slow replies are a loading service.
fn classify_probe_error(error: &reqwest::Error) -> Probe {
    if is_certificate_refused(error) {
        error!(reason = ?error, "The VM's certificate is refused, so it cannot become ready");
    }
    if error.is_connect() && !is_connection_refused(error) {
        Probe::VmUnreachable
    } else {
        Probe::ServiceStarting
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RegisterPayload {
    target_url: String,
}

#[derive(Serialize)]
struct RegisterResponse {
    status: &'static str,
    target_url: String,
}

struct InFlightGuard {
    state: Arc<AppState>,
    refreshes_idle: bool,
}

impl InFlightGuard {
    fn new(state: Arc<AppState>, refreshes_idle: bool) -> Self {
        state.in_flight.fetch_add(1, Ordering::SeqCst);
        if refreshes_idle {
            state.idle_stop_blockers.fetch_add(1, Ordering::SeqCst);
            state.touch_activity();
        }
        Self {
            state,
            refreshes_idle,
        }
    }
}

impl Drop for InFlightGuard {
    fn drop(&mut self) {
        self.state.in_flight.fetch_sub(1, Ordering::SeqCst);
        if self.refreshes_idle {
            self.state.idle_stop_blockers.fetch_sub(1, Ordering::SeqCst);
            self.state.touch_activity();
        }
    }
}

impl AppState {
    fn now_epoch() -> u64 {
        now_epoch()
    }

    fn touch_activity(&self) {
        self.last_activity_epoch
            .store(Self::now_epoch(), Ordering::Relaxed);
    }

    fn idle_secs(&self) -> u64 {
        let last = self.last_activity_epoch.load(Ordering::Relaxed);
        Self::now_epoch().saturating_sub(last)
    }

    async fn probe_upstream(&self) -> Probe {
        let base = self.target_url.read().await.clone();

        let url = format!(
            "{}/{}",
            base.trim_end_matches('/'),
            self.health_path.trim_start_matches('/')
        );

        let mut request = self.health_client.get(&url);
        if let (true, Some(auth)) = (self.ux.strict, &self.ux.upstream_auth) {
            request = request.header(header::AUTHORIZATION, auth.clone());
        }
        match request.send().await {
            Ok(resp) if self.ux.strict => match resp.status() {
                StatusCode::OK => Probe::Healthy,
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => Probe::Refused,
                _ => Probe::ServiceStarting,
            },
            Ok(resp) if resp.status().as_u16() < 500 => Probe::Healthy,
            Ok(_) => Probe::ServiceStarting,
            Err(error) => classify_probe_error(&error),
        }
    }

    async fn lifecycle_of_running_vm(&self) -> LifecycleState {
        if !self.ux.strict {
            return LifecycleState::Running;
        }
        match self.probe_upstream().await {
            Probe::Healthy => LifecycleState::Running,
            probe => LifecycleState::Unready {
                refused: probe == Probe::Refused,
            },
        }
    }

    fn lock_progress(&self) -> MutexGuard<'_, ColdStartProgress> {
        self.ux
            .progress
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn progress_snapshot(&self) -> ColdStartProgress {
        *self.lock_progress()
    }

    fn begin_cold_start(&self) {
        *self.lock_progress() = ColdStartProgress {
            phase: ColdStartPhase::CheckingVm,
            began: Some(Instant::now()),
        };
    }

    fn advance_phase(&self, phase: ColdStartPhase) {
        let mut progress = self.lock_progress();
        if phase > progress.phase {
            progress.phase = phase;
        }
    }

    fn finish_cold_start(&self, succeeded: bool) {
        self.lock_progress().phase = if succeeded {
            ColdStartPhase::Ready
        } else {
            ColdStartPhase::Failed
        };
    }

    async fn lifecycle_label(&self) -> LifecycleLabel {
        match &*self.lifecycle.lock().await {
            LifecycleState::Running => LifecycleLabel::Running,
            LifecycleState::Unready { .. } => LifecycleLabel::Unready,
            LifecycleState::Starting(_) => LifecycleLabel::Starting,
            LifecycleState::Stopping => LifecycleLabel::Stopping,
            LifecycleState::Uncertain => LifecycleLabel::Uncertain,
            LifecycleState::Stopped => LifecycleLabel::Stopped,
            LifecycleState::Spent => LifecycleLabel::Spent,
        }
    }

    async fn mark_uncertain_if_running(&self) {
        let mut lifecycle = self.lifecycle.lock().await;
        if matches!(&*lifecycle, LifecycleState::Running) {
            *lifecycle = LifecycleState::Uncertain;
        }
    }

    fn unfinished_start(&self) -> Option<Start> {
        let record = self.window.as_ref()?.record().ok()?;
        record.stopped_at.is_none().then_some(record.start)
    }

    fn start_is_unresolved(&self) -> bool {
        self.unfinished_start() == Some(Start::Pending)
    }

    /// Admit work under the lifecycle lock. Only the transition from Stopped owns a boot task.
    fn admit_start(self: &Arc<Self>, lifecycle: &mut LifecycleState) -> Result<(), String> {
        if matches!(
            lifecycle,
            LifecycleState::Starting(_) | LifecycleState::Stopping
        ) {
            return Ok(());
        }
        if let Some(message) = self.budget.refusal(Self::now_epoch()) {
            return Err(message);
        }
        if matches!(lifecycle, LifecycleState::Uncertain) {
            return Err(if self.start_is_unresolved() {
                START_UNRESOLVED_MESSAGE
            } else if self.ux.strict {
                VM_STARTING_MESSAGE
            } else {
                "VM state is uncertain; refusing request"
            }
            .to_owned());
        }
        if matches!(lifecycle, LifecycleState::Spent) {
            return Err(ACTIVATION_USED_MESSAGE.to_owned());
        }
        if let LifecycleState::Unready { refused } = lifecycle {
            if *refused {
                return Err(UPSTREAM_REFUSED_MESSAGE.to_owned());
            }
            self.touch_activity();
            return Err(VM_STARTING_MESSAGE.to_owned());
        }
        if matches!(lifecycle, LifecycleState::Stopped) {
            let (sender, receiver) = watch::channel(None);
            *lifecycle = LifecycleState::Starting(receiver);
            self.begin_cold_start();
            let state = Arc::clone(self);
            tokio::spawn(async move {
                let limit = state.cold_start_timeout;
                let limit = match &state.window {
                    Some(window) => limit.min(window.time_left()),
                    None => limit,
                };
                let boot = tokio::time::timeout(limit, state.perform_cold_start());
                let boot_result = match boot.await {
                    Ok(result) => result,
                    Err(_) => Err("Cold start timed out".to_owned()),
                };
                state.finish_cold_start(boot_result.is_ok());
                let next = match &boot_result {
                    Ok(()) => LifecycleState::Running,
                    Err(message) if fallback_eligible(message) => LifecycleState::Stopped,
                    Err(message) if message == ACTIVATION_USED_MESSAGE => LifecycleState::Spent,
                    Err(message) if message == UPSTREAM_REFUSED_MESSAGE => {
                        LifecycleState::Unready { refused: true }
                    }
                    Err(_) => LifecycleState::Uncertain,
                };
                *state.lifecycle.lock().await = next;
                sender.send_replace(Some(boot_result));
                state.ready_notify.notify_waiters();
            });
        }
        Ok(())
    }

    async fn ensure_awake(self: &Arc<Self>) -> Result<(), String> {
        loop {
            let notified = self.ready_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();

            let result = {
                let mut lifecycle = self.lifecycle.lock().await;
                self.admit_start(&mut lifecycle)?;
                match &*lifecycle {
                    LifecycleState::Running => return Ok(()),
                    LifecycleState::Starting(result) => Some(result.clone()),
                    LifecycleState::Stopping => None,
                    _ => unreachable!("admission starts stopped VMs and refuses uncertain ones"),
                }
            };
            if let Some(result) = result {
                return self.wait_for_start_result(result).await;
            }
            notified.await;
        }
    }

    async fn wait_for_start_result(
        &self,
        mut receiver: watch::Receiver<Option<Result<(), String>>>,
    ) -> Result<(), String> {
        loop {
            if let Some(result) = receiver.borrow_and_update().as_ref().cloned() {
                return result;
            }

            if receiver.changed().await.is_err() {
                let recovered = {
                    let mut lifecycle = self.lifecycle.lock().await;
                    if matches!(
                        &*lifecycle,
                        LifecycleState::Starting(active) if active.same_channel(&receiver)
                    ) {
                        *lifecycle = LifecycleState::Uncertain;
                        true
                    } else {
                        false
                    }
                };
                if recovered {
                    self.ready_notify.notify_waiters();
                }
                return Err("Cold-start task ended before publishing its result".to_owned());
            }
        }
    }

    async fn perform_cold_start(&self) -> Result<(), String> {
        let started = Instant::now();
        info!(
            provider = self.provider.name(),
            "Cold start triggered — checking VM state"
        );

        let status = self
            .provider
            .get_status()
            .await
            .map_err(|e| format!("Failed to query VM status: {e}"))?;

        match status {
            VmState::Running => {}
            VmState::Starting => self.advance_phase(ColdStartPhase::PoweringOn),
            VmState::StoppedAllocated if !self.provider.can_restart() => {
                return Err("VM is off but still allocated; releasing it".to_owned())
            }
            VmState::Stopped | VmState::StoppedAllocated => {
                self.advance_phase(ColdStartPhase::PoweringOn);
                if self.window.is_some() {
                    let needed = self.cold_start_timeout.as_secs();
                    self.budget.reserve(Self::now_epoch(), needed)?;
                }
                self.provider.start_vm().await.map_err(|e| match e {
                    e if is_out_of_stock(&e) => OUT_OF_STOCK_MESSAGE.to_owned(),
                    CloudError::ActivationUsed => ACTIVATION_USED_MESSAGE.to_owned(),
                    CloudError::Window(message) => message.to_owned(),
                    e => format!("Failed to start VM: {e}"),
                })?;
            }
            VmState::Stopping => return Err("VM is stopping; refusing to start".to_owned()),
            VmState::Unknown => return Err("VM state is unknown; refusing to start".to_owned()),
        }
        self.budget.begin_run(Self::now_epoch());

        while started.elapsed() < self.cold_start_timeout {
            match self.probe_upstream().await {
                Probe::Healthy => {
                    info!(
                        elapsed_secs = started.elapsed().as_secs_f32(),
                        "VM and wrapped service are healthy and ready"
                    );
                    self.touch_activity();
                    return Ok(());
                }
                Probe::ServiceStarting => self.advance_phase(ColdStartPhase::ModelLoading),
                Probe::VmUnreachable => self.advance_phase(ColdStartPhase::VmBooting),
                Probe::Refused => return Err(UPSTREAM_REFUSED_MESSAGE.to_owned()),
            }
            tokio::time::sleep(self.ux.poll_interval).await;
        }

        Err(format!(
            "Cold start timed out after {}s waiting for upstream health",
            self.cold_start_timeout.as_secs()
        ))
    }

    async fn wait_for_vm_stopped(&self, started: Instant) -> Result<(), VmState> {
        let mut last_state = VmState::Unknown;
        loop {
            let remaining = self.cold_start_timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(last_state);
            }

            match tokio::time::timeout(remaining, self.provider.get_status()).await {
                Ok(Ok(VmState::Stopped)) => return Ok(()),
                Ok(Ok(state)) => last_state = state,
                Ok(Err(error)) => {
                    warn!(error = %error, "Failed to query VM state while waiting for stop");
                    last_state = VmState::Unknown;
                }
                Err(_) => return Err(VmState::Unknown),
            }

            let remaining = self.cold_start_timeout.saturating_sub(started.elapsed());
            if remaining.is_zero() {
                return Err(last_state);
            }
            tokio::time::sleep(Duration::from_secs(1).min(remaining)).await;
        }
    }
}

fn lifecycle_for_initial_status(status: &Result<VmState, CloudError>) -> LifecycleState {
    match status {
        Ok(VmState::Running) => LifecycleState::Running,
        Ok(VmState::Stopped | VmState::StoppedAllocated) => LifecycleState::Stopped,
        _ => LifecycleState::Uncertain,
    }
}

const INVALID_TARGET_URL: &str = "Target URL must be an absolute HTTP(S) URL with a host";

fn validate_target_url(target_url: &str) -> Result<(), &'static str> {
    let url = reqwest::Url::parse(target_url).map_err(|_| INVALID_TARGET_URL)?;
    if matches!(url.scheme(), "http" | "https") && url.host_str().is_some() {
        Ok(())
    } else {
        Err(INVALID_TARGET_URL)
    }
}

fn validate_proxy_listener(
    listen: SocketAddr,
    proxy_token: Option<&str>,
) -> Result<(), &'static str> {
    if listen.ip().is_loopback() || matches!(proxy_token, Some(token) if !token.is_empty()) {
        Ok(())
    } else {
        Err("A proxy token is required for non-loopback listeners")
    }
}

fn forwarded(cfg: &ProxyConfig) -> Result<Vec<header::HeaderName>, String> {
    if !cfg.strict_upstream && !cfg.forward_headers.is_empty() {
        return Err("--forward-header requires --strict-upstream".into());
    }
    let allowed = |name: &header::HeaderName| {
        let name = name.as_str();
        !["authorization", "cookie", "host"].contains(&name)
            && !HOP_BY_HOP_HEADERS.contains(&name)
            && !name.starts_with("x-serverlessify-")
    };
    cfg.forward_headers
        .iter()
        .map(|given| match given.trim().parse() {
            Ok(name) if allowed(&name) => Ok(name),
            _ => Err(format!("--forward-header cannot be used for {given:?}")),
        })
        .collect()
}

fn validate_strict_upstream(cfg: &ProxyConfig) -> Result<(), &'static str> {
    let given = |value: &Option<String>| value.as_deref().is_some_and(|v| !v.trim().is_empty());
    if !cfg.strict_upstream {
        Ok(())
    } else if !given(&cfg.upstream_bearer) || !given(&cfg.proxy_token) {
        Err("--strict-upstream requires a nonblank --upstream-bearer and --proxy-token")
    } else if !cfg.wake_on_completions_only {
        Err("--strict-upstream requires --wake-on-completions-only")
    } else if given(&cfg.fallback_url) || given(&cfg.admin_token) {
        Err("--strict-upstream allows neither fallbacks nor target registration")
    } else if cfg.window.is_some() && cfg.daily_limit_hours > 0.0 && cfg.daily_state_file.is_none()
    {
        Err("--window-file requires --daily-state-file unless --daily-limit-hours is 0")
    } else {
        Ok(())
    }
}

/// Strict mode sends a credential on every call, so it never leaves for a redirect or a proxy.
/// `ca` replaces the public certificate authorities and rules out plain HTTP.
pub(crate) fn upstream_client(
    strict: bool,
    health: bool,
    ca: Option<&std::path::Path>,
) -> Result<reqwest::Client, Box<dyn std::error::Error>> {
    let mut builder = reqwest::Client::builder();
    if let Some(ca) = ca {
        let trusted = std::fs::read(ca)
            .map_err(|error| error.to_string())
            .and_then(|pem| {
                reqwest::Certificate::from_pem_bundle(&pem).map_err(|error| error.to_string())
            })
            .map_err(|error| format!("cannot use the CA file {}: {error}", ca.display()))?;
        if trusted.is_empty() {
            return Err(format!("the CA file {} holds no certificate", ca.display()).into());
        }
        builder = builder.tls_built_in_root_certs(false).https_only(true);
        for certificate in trusted {
            builder = builder.add_root_certificate(certificate);
        }
    }
    builder = if health {
        builder
            .connect_timeout(Duration::from_secs(2))
            .timeout(Duration::from_secs(3))
    } else {
        builder.connect_timeout(Duration::from_secs(15))
    };
    if strict {
        builder = builder.no_proxy();
    }
    if strict || !health {
        builder = builder.redirect(reqwest::redirect::Policy::none());
    }
    Ok(builder.build()?)
}

pub async fn run_proxy(cfg: ProxyConfig) -> Result<(), Box<dyn std::error::Error>> {
    if let Err(message) = validate_target_url(&cfg.target_url) {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, message).into());
    }
    if let Err(message) = validate_proxy_listener(cfg.listen, cfg.proxy_token.as_deref()) {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, message).into());
    }

    if cfg.wake_on_model_metadata
        && (!cfg.wake_on_completions_only
            || cfg
                .proxy_token
                .as_deref()
                .unwrap_or_default()
                .trim()
                .is_empty())
    {
        return Err(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            "--wake-on-model-metadata requires --wake-on-completions-only and a nonblank --proxy-token",
        )
        .into());
    }
    if let Err(message) = validate_strict_upstream(&cfg) {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, message).into());
    }
    let forward_headers = forwarded(&cfg)?;
    let upstream_ca = cfg.upstream_ca.as_deref();
    if upstream_ca.is_some() && !cfg.target_url.starts_with("https://") {
        return Err("--upstream-ca-file requires an https:// target URL".into());
    }
    let tls = cfg
        .tls
        .as_ref()
        .map(|(cert, key)| crate::tls::acceptor(cert, key))
        .transpose()?;

    let initial_status = cfg.provider.get_status().await;
    let initial_vm_state = initial_status
        .as_ref()
        .map(|state| *state)
        .unwrap_or(VmState::Unknown);
    let initial_lifecycle = match lifecycle_for_initial_status(&initial_status) {
        _ if initial_vm_state == VmState::StoppedAllocated && !cfg.provider.can_restart() => {
            LifecycleState::Uncertain
        }
        LifecycleState::Running if cfg.strict_upstream => {
            LifecycleState::Unready { refused: false }
        }
        lifecycle => lifecycle,
    };

    info!(
        provider = cfg.provider.name(),
        ?initial_vm_state,
        target = %cfg.target_url,
        idle_timeout_secs = cfg.idle_timeout_secs,
        daily_limit_hours = cfg.daily_limit_hours,
        "Starting serverlessify wake-proxy"
    );

    let upstream_auth = cfg
        .upstream_bearer
        .filter(|token| !token.is_empty())
        .map(|token| {
            HeaderValue::from_str(&format!("Bearer {token}")).map(|mut value| {
                value.set_sensitive(true);
                value
            })
        })
        .transpose()
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "The upstream bearer token is not a valid header value",
            )
        })?;
    let auth = cfg
        .fallback_bearer
        .filter(|token| !token.is_empty())
        .map(|token| {
            HeaderValue::from_str(&format!("Bearer {token}")).map(|mut value| {
                value.set_sensitive(true);
                value
            })
        })
        .transpose()
        .map_err(|_| {
            std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                "The fallback bearer token is not a valid header value",
            )
        })?;
    let model = cfg.fallback_model.filter(|model| !model.is_empty());
    let mut fallbacks = Vec::new();
    for url in split_fallback_urls(cfg.fallback_url.as_deref()) {
        if let Err(message) = validate_target_url(&url) {
            return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, message).into());
        }
        info!(fallback = %url, index = fallbacks.len(), "Fallback upstream configured");
        fallbacks.push(Fallback {
            url,
            auth: auth.clone(),
            model: model.clone(),
            redirect_delay: Duration::from_secs(150),
            last_used: AtomicU64::new(0),
        });
    }
    let ux = ColdStartUx {
        upstream_auth,
        status_interval: Duration::from_secs(cfg.status_interval_secs.max(1)),
        wake_on_completions_only: cfg.wake_on_completions_only,
        wake_on_model_metadata: cfg.wake_on_model_metadata,
        strict: cfg.strict_upstream,
        forward_headers,
        fallbacks,
        ..ColdStartUx::default()
    };

    let budget = DailyBudget::new(
        cfg.daily_limit_hours,
        cfg.daily_state_file,
        AppState::now_epoch(),
    );
    budget.reconcile_startup(!matches!(
        initial_vm_state,
        VmState::Stopped | VmState::StoppedAllocated
    ));
    let fallback_keepalive = Duration::from_secs(cfg.fallback_keepalive_secs.max(1));
    let fallback_keepalive_idle = Duration::from_secs(cfg.fallback_keepalive_idle_secs);
    let fallback_keepalive_enabled = cfg.fallback_keepalive_secs > 0;
    let fallback_count = ux.fallbacks.len();
    let state = Arc::new(AppState {
        provider: cfg.provider,
        target_url: RwLock::new(cfg.target_url),
        health_path: cfg.health_path,
        idle_timeout: Duration::from_secs(cfg.idle_timeout_secs),
        cold_start_timeout: Duration::from_secs(cfg.cold_start_timeout_secs),
        admin_token: cfg.admin_token,
        proxy_token: cfg.proxy_token.filter(|token| !token.is_empty()),
        proxy_token_header: cfg.proxy_token_header,
        http_client: upstream_client(cfg.strict_upstream, false, upstream_ca)?,
        health_client: upstream_client(cfg.strict_upstream, true, upstream_ca)?,
        in_flight: AtomicUsize::new(0),
        idle_stop_blockers: AtomicUsize::new(0),
        last_activity_epoch: AtomicU64::new(AppState::now_epoch()),
        lifecycle: Mutex::new(initial_lifecycle),
        ready_notify: Notify::new(),
        ux,
        budget,
        fallback_keepalive_idle,
        window: cfg.window,
    });

    spawn_idle_watcher(Arc::clone(&state), Duration::from_secs(15));
    if fallback_keepalive_enabled && fallback_count > 0 {
        info!(
            interval_secs = fallback_keepalive.as_secs(),
            idle_secs = fallback_keepalive_idle.as_secs(),
            "Fallback keep-alive enabled"
        );
        spawn_fallback_keepalive(Arc::clone(&state), fallback_keepalive);
    }

    let app = Router::new()
        .route("/_serverlessify/register", post(handle_register))
        .route("/_serverlessify/status", get(handle_status))
        .fallback(any(handle_proxy))
        .with_state(state);

    let listener = tokio::net::TcpListener::bind(cfg.listen).await?;
    info!(addr = %cfg.listen, tls = tls.is_some(), "Proxy listening for incoming traffic");
    match tls {
        Some(tls) => crate::tls::serve(listener, tls, app).await,
        None => axum::serve(listener, app).await?,
    }

    Ok(())
}

fn spawn_idle_watcher(state: Arc<AppState>, poll_interval: Duration) {
    enum IdleAction {
        None,
        Stop { reason: &'static str },
        Reconcile,
    }

    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(poll_interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;

            let action = {
                let now = AppState::now_epoch();
                let mut lifecycle = state.lifecycle.lock().await;
                match &*lifecycle {
                    LifecycleState::Uncertain => IdleAction::Reconcile,
                    LifecycleState::Running | LifecycleState::Unready { .. } => {
                        state.budget.begin_run(now);
                        let idle = state.idle_stop_blockers.load(Ordering::SeqCst) == 0
                            && state.idle_secs() >= state.idle_timeout.as_secs();
                        let busy = state.in_flight.load(Ordering::SeqCst) > 0;
                        let window_over = state.window.as_ref().is_some_and(|w| w.must_stop(busy));
                        let reason = if state.budget.exhausted(now) {
                            Some("Daily limit reached; shutting down VM")
                        } else if window_over {
                            Some("Activation window closed; shutting down VM")
                        } else {
                            idle.then_some("Idle timeout reached; shutting down VM")
                        };
                        if let Some(reason) = reason {
                            *lifecycle = LifecycleState::Stopping;
                            IdleAction::Stop { reason }
                        } else if matches!(&*lifecycle, LifecycleState::Unready { .. }) {
                            IdleAction::Reconcile
                        } else {
                            IdleAction::None
                        }
                    }
                    LifecycleState::Stopped => {
                        state.budget.end_run(now);
                        // Reading the status again writes a stop receipt that could not be saved.
                        if state.unfinished_start() == Some(Start::Accepted) {
                            IdleAction::Reconcile
                        } else {
                            IdleAction::None
                        }
                    }
                    LifecycleState::Spent => {
                        state.budget.end_run(now);
                        IdleAction::Reconcile
                    }
                    _ => IdleAction::None,
                }
            };
            state.budget.checkpoint(AppState::now_epoch());

            match action {
                IdleAction::None => continue,
                IdleAction::Reconcile => {
                    let status =
                        tokio::time::timeout(state.cold_start_timeout, state.provider.get_status())
                            .await;
                    let next_lifecycle = match status {
                        Ok(Ok(VmState::Running)) => state.lifecycle_of_running_vm().await,
                        Ok(Ok(VmState::Stopped)) => LifecycleState::Stopped,
                        Ok(Ok(VmState::StoppedAllocated)) if !state.provider.can_restart() => {
                            LifecycleState::Stopping
                        }
                        _ => LifecycleState::Uncertain,
                    };
                    if matches!(next_lifecycle, LifecycleState::Uncertain)
                        && state.start_is_unresolved()
                    {
                        error!("The provider does not know this start; the window stays blocked");
                    }
                    let release = matches!(next_lifecycle, LifecycleState::Stopping);
                    let reconciled = {
                        let mut lifecycle = state.lifecycle.lock().await;
                        match (&*lifecycle, &next_lifecycle) {
                            (LifecycleState::Spent, LifecycleState::Stopped) => false,
                            (
                                LifecycleState::Uncertain
                                | LifecycleState::Unready { .. }
                                | LifecycleState::Spent,
                                _,
                            ) => {
                                *lifecycle = next_lifecycle;
                                true
                            }
                            _ => false,
                        }
                    };
                    if reconciled {
                        state.ready_notify.notify_waiters();
                        if release {
                            info!("The VM is off but still billed; releasing it");
                            shut_down(&state).await;
                        }
                    }
                }
                IdleAction::Stop { reason } => {
                    info!(
                        idle_secs = state.idle_secs(),
                        in_flight = state.in_flight.load(Ordering::SeqCst),
                        idle_stop_blockers = state.idle_stop_blockers.load(Ordering::SeqCst),
                        "{reason}"
                    );
                    shut_down(&state).await;
                }
            }
        }
    });
}

/// Stops the VM and waits for the provider to confirm it. The caller has set `Stopping`.
async fn shut_down(state: &AppState) {
    let stop_started = Instant::now();
    let stop_result =
        tokio::time::timeout(state.cold_start_timeout, state.provider.stop_vm()).await;
    let (next_lifecycle, stop_error) = match stop_result {
        Ok(Ok(())) => match state.wait_for_vm_stopped(stop_started).await {
            Ok(()) => (LifecycleState::Stopped, None),
            Err(last_state) => {
                let next = match last_state {
                    VmState::Running => state.lifecycle_of_running_vm().await,
                    VmState::Stopped => LifecycleState::Stopped,
                    _ => LifecycleState::Uncertain,
                };
                (
                    next,
                    Some(format!(
                        "Accepted VM stop was not confirmed; last provider state: {last_state:?}"
                    )),
                )
            }
        },
        Ok(Err(error)) => (
            LifecycleState::Uncertain,
            Some(format!("Failed to stop VM: {error}")),
        ),
        Err(_) => (
            LifecycleState::Uncertain,
            Some("Timed out while requesting VM shutdown".to_owned()),
        ),
    };
    if matches!(next_lifecycle, LifecycleState::Stopped) {
        state.budget.end_run(AppState::now_epoch());
    }
    {
        let mut lifecycle = state.lifecycle.lock().await;
        *lifecycle = next_lifecycle;
    }
    state.ready_notify.notify_waiters();
    if let Some(err) = stop_error {
        error!(error = %err, "Idle-stop operation failed");
    }
}

/// A used fallback stays warm only for the idle window after its last request.
fn keepalive_due(last_used: u64, now: u64, idle: Duration) -> bool {
    last_used != 0 && now.saturating_sub(last_used) < idle.as_secs()
}

/// Pings fallbacks that recently served a client so a serverless upstream (Modal, Lambda) never
/// scales to zero between requests. Pings stop on their own once each fallback's idle window lapses,
/// so an unused deployment still turns off.
fn spawn_fallback_keepalive(state: Arc<AppState>, interval: Duration) {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let now = AppState::now_epoch();
            let due: Vec<usize> = (0..state.ux.fallbacks.len())
                .filter(|index| {
                    keepalive_due(
                        state.ux.fallbacks[*index].last_used.load(Ordering::Relaxed),
                        now,
                        state.fallback_keepalive_idle,
                    )
                })
                .collect();
            for index in due {
                let fallback = &state.ux.fallbacks[index];
                let url = format!("{}/health", fallback.url.trim_end_matches('/'));
                let mut request = state.http_client.get(&url).timeout(Duration::from_secs(25));
                if let Some(auth) = &fallback.auth {
                    request = request.header(header::AUTHORIZATION, auth.clone());
                }
                match request.send().await {
                    Ok(response) => debug!(
                        fallback = %fallback.url,
                        index,
                        status = %response.status(),
                        "Fallback keep-alive"
                    ),
                    Err(error) => debug!(
                        fallback = %fallback.url,
                        index,
                        %error,
                        "Fallback keep-alive failed"
                    ),
                }
            }
        }
    });
}

fn registration_target_allowed(
    target_url: &str,
    current_url: &str,
    provider_ip: Option<IpAddr>,
) -> Option<bool> {
    let Ok(target) = reqwest::Url::parse(target_url) else {
        return Some(false);
    };
    let Ok(current) = reqwest::Url::parse(current_url) else {
        return Some(false);
    };
    let Some(target_ip) = url_ip(&target) else {
        return Some(false);
    };
    let expected_ip = provider_ip.or_else(|| url_ip(&current).filter(|ip| ip.is_loopback()));
    let Some(expected_ip) = expected_ip else {
        return None;
    };

    Some(
        matches!(target.scheme(), "http" | "https")
            && target.scheme() == current.scheme()
            && target.username().is_empty()
            && target.password().is_none()
            && target.path() == "/"
            && target.query().is_none()
            && target.fragment().is_none()
            && target.port_or_known_default() == current.port_or_known_default()
            && target_ip == expected_ip,
    )
}

async fn handle_register(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(payload): Json<RegisterPayload>,
) -> impl IntoResponse {
    let Some(expected) = state
        .admin_token
        .as_deref()
        .filter(|value| !value.is_empty())
    else {
        return (StatusCode::FORBIDDEN, "Registration is disabled").into_response();
    };
    let provided = headers
        .get("x-serverlessify-token")
        .and_then(|value| value.to_str().ok());
    if provided != Some(expected) {
        return (StatusCode::UNAUTHORIZED, "Invalid authorization").into_response();
    }

    let target_url = match reqwest::Url::parse(&payload.target_url) {
        Ok(target) => target.to_string().trim_end_matches('/').to_owned(),
        Err(_) => {
            return (StatusCode::BAD_REQUEST, "Invalid registration target").into_response();
        }
    };
    let current_url = state.target_url.read().await.clone();
    let provider_ip = match state.provider.get_public_ip().await {
        Ok(ip) => ip,
        Err(error) => {
            warn!(error = %error, "Could not verify registration target");
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "Could not verify registration target",
            )
                .into_response();
        }
    };
    match registration_target_allowed(&target_url, &current_url, provider_ip) {
        Some(true) => {}
        Some(false) => {
            return (StatusCode::BAD_REQUEST, "Invalid registration target").into_response();
        }
        None => {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                "Could not verify registration target",
            )
                .into_response();
        }
    }

    {
        let mut target = state.target_url.write().await;
        *target = target_url.clone();
    }

    info!(target_url = %target_url, "Registered wrapped VM workload");

    (
        StatusCode::OK,
        Json(RegisterResponse {
            status: "registered",
            target_url,
        }),
    )
        .into_response()
}

const MAX_COMPLETION_BODY_BYTES: usize = 64 * 1024 * 1024;
const STATUS_CHANNEL_DEPTH: usize = 32;

fn tokenless_local_request_ok(headers: &HeaderMap) -> bool {
    if headers.contains_key(header::ORIGIN) {
        return false;
    }
    if headers.get("sec-fetch-site").is_some_and(|value| {
        value
            .to_str()
            .map_or(true, |site| !site.eq_ignore_ascii_case("none"))
    }) {
        return false;
    }
    let Some(authority) = headers
        .get(header::HOST)
        .and_then(|value| value.to_str().ok())
    else {
        return false;
    };
    let Ok(url) = reqwest::Url::parse(&format!("http://{authority}")) else {
        return false;
    };
    if url.path() != "/"
        || url.query().is_some()
        || url.fragment().is_some()
        || !url.username().is_empty()
        || url.password().is_some()
    {
        return false;
    }
    url.host_str()
        .is_some_and(|host| host.eq_ignore_ascii_case("localhost"))
        || url_ip(&url).is_some_and(|address| address.is_loopback())
}

fn proxy_access_failure(state: &AppState, headers: &HeaderMap) -> Option<StatusCode> {
    match state.proxy_token.as_deref() {
        None => (!tokenless_local_request_ok(headers)).then_some(StatusCode::FORBIDDEN),
        Some(expected) => {
            let actual = headers
                .get(&state.proxy_token_header)
                .and_then(|value| value.to_str().ok());
            (actual != Some(expected)).then_some(StatusCode::UNAUTHORIZED)
        }
    }
}

async fn handle_status(State(state): State<Arc<AppState>>, headers: HeaderMap) -> Response {
    if let Some(status) = proxy_access_failure(&state, &headers) {
        return (status, "Request denied").into_response();
    }

    let lifecycle = state.lifecycle_label().await;
    let progress = state.progress_snapshot();
    let starting = lifecycle == LifecycleLabel::Starting;
    let cold_start = progress.began.filter(|_| starting);
    let budget = state.budget.snapshot(AppState::now_epoch());
    Json(serde_json::json!({
        "lifecycle": lifecycle.as_str(),
        "phase": starting.then(|| progress.phase.as_str()),
        "cold_start_elapsed_secs": cold_start.map(|began| began.elapsed().as_secs()),
        "in_flight": state.in_flight.load(Ordering::SeqCst),
        "idle_secs": state.idle_secs(),
        "daily_limit_secs": budget.limit_secs,
        "daily_used_secs": budget.used_secs,
        "daily_remaining_secs": budget.remaining_secs(),
        "window": state.window.as_ref().map(|window| match window.record() {
            Ok(record) => serde_json::json!(record),
            Err(message) => serde_json::json!({ "error": message }),
        }),
    }))
    .into_response()
}

enum UpstreamBody {
    Stream(Body),
    Buffered(Bytes),
}
struct UpstreamSendError {
    error: reqwest::Error,
    client_body_failed: bool,
}

const HOP_BY_HOP_HEADERS: [&str; 9] = [
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "proxy-connection",
    "te",
    "trailer",
    "transfer-encoding",
    "upgrade",
];

fn strip_hop_by_hop(headers: &mut HeaderMap) {
    let connection_tokens = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(str::to_ascii_lowercase)
        .collect::<Vec<_>>();
    for name in connection_tokens {
        headers.remove(name.as_str());
    }
    for name in HOP_BY_HOP_HEADERS {
        headers.remove(name);
    }
}

impl AppState {
    fn upstream_headers(
        &self,
        parts: &Parts,
        buffered: bool,
        identity_encoding: bool,
    ) -> HeaderMap {
        let mut headers = parts.headers.clone();
        strip_hop_by_hop(&mut headers);
        headers.remove(header::HOST);
        headers.remove("x-serverlessify-proxy-token");
        headers.remove("x-serverlessify-token");
        if self.ux.strict {
            headers = STRICT_REQUEST_HEADERS
                .into_iter()
                .map(header::HeaderName::from_static)
                .chain(self.ux.forward_headers.iter().cloned())
                .filter_map(|name| {
                    let value = headers.get(&name)?.clone();
                    Some((name, value))
                })
                .collect();
        }
        if buffered {
            headers.remove(header::CONTENT_LENGTH);
        }
        if identity_encoding {
            headers.insert(
                header::ACCEPT_ENCODING,
                HeaderValue::from_static("identity"),
            );
        }
        if let Some(auth) = &self.ux.upstream_auth {
            headers.insert(header::AUTHORIZATION, auth.clone());
        }
        headers
    }
    async fn send_upstream(
        &self,
        parts: &Parts,
        body: UpstreamBody,
        identity_encoding: bool,
    ) -> Result<reqwest::Response, UpstreamSendError> {
        let base_url = self.target_url.read().await.clone();
        let path_and_query = parts
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/");
        let url = format!("{}{}", base_url.trim_end_matches('/'), path_and_query);
        let buffered = matches!(body, UpstreamBody::Buffered(_));
        let request = self
            .http_client
            .request(parts.method.clone(), url)
            .headers(self.upstream_headers(parts, buffered, identity_encoding));
        let (request, source_body_failure) = match body {
            UpstreamBody::Stream(body) => {
                let source_body_failure = Arc::new(AtomicBool::new(false));
                let stream_failure = Arc::clone(&source_body_failure);
                let body = body.into_data_stream().inspect(move |result| {
                    if result.is_err() {
                        stream_failure.store(true, Ordering::SeqCst);
                    }
                });
                (
                    request.body(reqwest::Body::wrap_stream(body)),
                    Some(source_body_failure),
                )
            }
            UpstreamBody::Buffered(bytes) => (request.body(bytes), None),
        };
        request.send().await.map_err(|error| UpstreamSendError {
            error,
            client_body_failed: source_body_failure
                .map(|failed| failed.load(Ordering::SeqCst))
                .unwrap_or(false),
        })
    }

    /// Records that a fallback served a response, so keep-alive pings follow it.
    fn mark_fallback_used(&self, index: usize) {
        if let Some(fallback) = self.ux.fallbacks.get(index) {
            fallback
                .last_used
                .store(AppState::now_epoch(), Ordering::Relaxed);
        }
    }

    /// Sends a completion through the ordered fallback chain; `None` when none are configured.
    /// Transport failures and non-success statuses advance to the next entry. The client's own
    /// credentials and the VM bearer are never forwarded.
    async fn send_fallback(&self, parts: &Parts, body: &Bytes) -> Option<FallbackAttempt> {
        if self.ux.fallbacks.is_empty() {
            return None;
        }
        let mut last: Option<FallbackAttempt> = None;
        for (index, fallback) in self.ux.fallbacks.iter().enumerate() {
            let attempt = self.send_one_fallback(fallback, parts, body).await;
            match &attempt {
                Ok(response) if response.status().is_success() => {
                    self.mark_fallback_used(index);
                    return Some(FallbackAttempt {
                        index,
                        result: attempt,
                    });
                }
                Ok(response) => {
                    // Only a served response proves the fallback is worth keeping warm; a 5xx
                    // (boot killed, OOM) must not start 15 minutes of wake pings that never
                    // serve a client.
                    warn!(
                        fallback = %fallback.url,
                        index,
                        status = %response.status(),
                        "Fallback upstream failed; trying next"
                    );
                    last = Some(FallbackAttempt {
                        index,
                        result: attempt,
                    });
                }
                Err(error) => {
                    warn!(
                        fallback = %fallback.url,
                        index,
                        %error,
                        "Fallback request failed; trying next"
                    );
                    last = Some(FallbackAttempt {
                        index,
                        result: attempt,
                    });
                }
            }
        }
        last
    }

    async fn send_one_fallback(
        &self,
        fallback: &Fallback,
        parts: &Parts,
        body: &Bytes,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let path = parts
            .uri
            .path_and_query()
            .map(|pq| pq.as_str())
            .unwrap_or("/");
        let body = match &fallback.model {
            Some(model) => with_model(body, model),
            None => body.clone(),
        };
        let mut headers = self.upstream_headers(parts, true, true);
        headers.remove(header::AUTHORIZATION);
        if let Some(auth) = &fallback.auth {
            headers.insert(header::AUTHORIZATION, auth.clone());
        }

        let started = Instant::now();
        let mut url = fallback.url.trim_end_matches('/').to_owned() + path;
        let mut method = parts.method.clone();
        let mut include_body = true;
        loop {
            let mut request = self
                .http_client
                .request(method.clone(), &url)
                .headers(headers.clone());
            if include_body {
                request = request.body(body.clone());
            }
            let result = request.send().await;
            match result {
                Ok(response)
                    if matches!(
                        response.status(),
                        StatusCode::SEE_OTHER
                            | StatusCode::TEMPORARY_REDIRECT
                            | StatusCode::PERMANENT_REDIRECT
                    ) =>
                {
                    if started.elapsed() >= Duration::from_secs(900) {
                        return Ok(response);
                    }
                    let Some(location) = response
                        .headers()
                        .get(header::LOCATION)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned)
                    else {
                        return Ok(response);
                    };
                    let Ok(base) = reqwest::Url::parse(&url) else {
                        return Ok(response);
                    };
                    let Ok(next) = base.join(&location) else {
                        return Ok(response);
                    };
                    url = next.to_string();
                    method = reqwest::Method::GET;
                    include_body = false;
                    tokio::time::sleep(fallback.redirect_delay).await;
                }
                other => return other,
            }
        }
    }
}

fn is_out_of_stock(error: &CloudError) -> bool {
    let CloudError::Api { status: 412, body } = error else {
        return false;
    };
    serde_json::from_str::<serde_json::Value>(body)
        .ok()
        .and_then(|value| {
            value
                .get("type")
                .and_then(|t| t.as_str())
                .map(str::to_owned)
        })
        .as_deref()
        == Some("out_of_stock")
}

fn fallback_eligible(err: &str) -> bool {
    err.starts_with(LIMIT_REFUSAL_PREFIX) || err == OUT_OF_STOCK_MESSAGE
}

fn with_model(body: &Bytes, model: &str) -> Bytes {
    match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(mut value) if value.is_object() => {
            value["model"] = serde_json::Value::String(model.to_owned());
            serde_json::to_vec(&value)
                .map(Bytes::from)
                .unwrap_or_else(|_| body.clone())
        }
        _ => body.clone(),
    }
}

fn split_fallback_urls(raw: Option<&str>) -> Vec<String> {
    raw.unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|url| !url.is_empty())
        .map(str::to_owned)
        .collect()
}

async fn forward_fallback(
    state: &Arc<AppState>,
    guard: InFlightGuard,
    parts: &Parts,
    body: &Bytes,
    reason: &str,
) -> Option<Response> {
    let attempt = state.send_fallback(parts, body).await?;
    warn!(
        reason,
        index = attempt.index,
        "VM unavailable; answering from fallback"
    );
    let resp = match attempt.result {
        Ok(resp) => resp,
        Err(error) => {
            warn!(%error, "Fallback request failed");
            return Some((StatusCode::BAD_GATEWAY, "Fallback request failed").into_response());
        }
    };
    let mut headers = resp.headers().clone();
    strip_hop_by_hop(&mut headers);
    let mut builder = Response::builder()
        .status(resp.status())
        .header("x-serverlessify-fallback", "1")
        .header("x-serverlessify-fallback-index", attempt.index.to_string());
    for (key, value) in &headers {
        builder = builder.header(key, value);
    }
    let stream = resp.bytes_stream().inspect(move |_| {
        let _ = &guard;
    });
    Some(
        builder
            .body(Body::from_stream(stream))
            .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response()),
    )
}

async fn relay_fallback(
    id: &str,
    model: &str,
    seq: u64,
    reason: &str,
    attempt: FallbackAttempt,
    tx: &mpsc::Sender<Bytes>,
) {
    warn!(
        reason,
        index = attempt.index,
        "VM unavailable; answering from fallback"
    );
    let note = format!("{reason}. Answering from the fallback model.\n\n");
    if tx
        .send(sse::status_chunk(id, model, seq, &note))
        .await
        .is_err()
    {
        return;
    }
    let resp = match attempt.result {
        Ok(resp) if resp.status().is_success() => resp,
        Ok(resp) => {
            let status = resp.status().as_u16();
            let text = resp.text().await.unwrap_or_default();
            let _ = tx
                .send(sse::error_events(&sse::upstream_error_message(
                    status, &text,
                )))
                .await;
            return;
        }
        Err(error) => {
            warn!(%error, "Fallback request failed");
            let _ = tx.send(sse::error_events("fallback request failed")).await;
            return;
        }
    };
    let mut chunks = resp.bytes_stream();
    while let Some(next) = chunks.next().await {
        match next {
            Ok(chunk) => {
                if tx.send(chunk).await.is_err() {
                    return;
                }
            }
            Err(error) => {
                warn!(%error, "Fallback stream failed");
                let _ = tx
                    .send(sse::error_events("fallback stream interrupted"))
                    .await;
                return;
            }
        }
    }
}

const OUT_OF_STOCK_MESSAGE: &str =
    "VM out of stock: the cloud provider has no capacity for this server type right now";

fn vm_starting() -> Response {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        [(header::RETRY_AFTER, "5")],
        VM_STARTING_MESSAGE,
    )
        .into_response()
}

fn unavailable(err: &str) -> Response {
    if err == VM_STARTING_MESSAGE {
        return vm_starting();
    }
    error!(error = %err, "Request unavailable");
    if matches!(
        err,
        UPSTREAM_REFUSED_MESSAGE
            | ACTIVATION_USED_MESSAGE
            | WINDOW_CLOSED_MESSAGE
            | WINDOW_UNREADABLE_MESSAGE
            | START_UNRESOLVED_MESSAGE
    ) {
        // Clients retry every 5xx, and retrying cannot fix any of these.
        return (StatusCode::FAILED_DEPENDENCY, err.to_owned()).into_response();
    }
    let body = if err.starts_with(LIMIT_REFUSAL_PREFIX) || err.starts_with(OUT_OF_STOCK_MESSAGE) {
        err.to_owned()
    } else {
        "Service temporarily unavailable".to_owned()
    };
    (StatusCode::SERVICE_UNAVAILABLE, body).into_response()
}

async fn handle_proxy(State(state): State<Arc<AppState>>, req: Request) -> Response {
    if let Some(status) = proxy_access_failure(&state, req.headers()) {
        return (status, "Request denied").into_response();
    }

    if state.ux.strict && req.uri().query().is_some() {
        return (StatusCode::BAD_REQUEST, "Query strings are not forwarded").into_response();
    }

    if let Some(Err(message)) = state.window.as_ref().map(|window| window.admit()) {
        return unavailable(message);
    }

    let metadata_wake = state.ux.wake_on_model_metadata
        && req.method() == Method::GET
        && req.uri().path() == "/model-metadata";
    let completion = sse::is_completion_call(req.method(), req.uri().path());
    if metadata_wake || (state.ux.strict && completion) {
        let guard = {
            let mut lifecycle = state.lifecycle.lock().await;
            if let Err(err) = state.admit_start(&mut lifecycle) {
                return unavailable(&err);
            }
            if matches!(*lifecycle, LifecycleState::Starting(_)) {
                state.touch_activity();
                return vm_starting();
            }
            if !matches!(*lifecycle, LifecycleState::Running) {
                return (StatusCode::SERVICE_UNAVAILABLE, "The VM is stopping.").into_response();
            }
            InFlightGuard::new(Arc::clone(&state), true)
        };
        let (parts, body) = req.into_parts();
        return forward_upstream(state, guard, parts, UpstreamBody::Stream(body)).await;
    }

    let chat_completion = sse::is_chat_completion_call(req.method(), req.uri().path());
    let completions_only = state.ux.wake_on_completions_only;
    let guard = InFlightGuard::new(Arc::clone(&state), completion || !completions_only);
    let (parts, body) = req.into_parts();

    if !completion {
        if completions_only {
            match &*state.lifecycle.lock().await {
                LifecycleState::Running => {}
                LifecycleState::Unready { refused: true } => {
                    return unavailable(UPSTREAM_REFUSED_MESSAGE)
                }
                LifecycleState::Spent => return unavailable(ACTIVATION_USED_MESSAGE),
                _ => {
                    return (
                        StatusCode::SERVICE_UNAVAILABLE,
                        "The VM is off. A chat completion request starts it.",
                    )
                        .into_response()
                }
            }
        } else if let Err(err) = state.ensure_awake().await {
            return unavailable(&err);
        }
        return forward_upstream(state, guard, parts, UpstreamBody::Stream(body)).await;
    }

    let body = match to_bytes(body, MAX_COMPLETION_BODY_BYTES).await {
        Ok(body) => body,
        Err(err) => {
            warn!(error = %err, "Could not read completion request body");
            return (StatusCode::BAD_REQUEST, "Could not read request body").into_response();
        }
    };

    if chat_completion {
        if let Some(streaming) = sse::parse_streaming_completion(&body) {
            if state.lifecycle_label().await != LifecycleLabel::Running {
                return stream_cold_start(state, guard, parts, body, streaming.model);
            }
        }
    }

    match state.ensure_awake().await {
        Ok(()) => forward_upstream(state, guard, parts, UpstreamBody::Buffered(body)).await,
        Err(err) => {
            if fallback_eligible(&err) {
                if let Some(response) = forward_fallback(&state, guard, &parts, &body, &err).await {
                    return response;
                }
            }
            unavailable(&err)
        }
    }
}

/// Ends a response with an error at the deadline, so a cut answer never looks complete.
fn cut_at<S, E>(
    body: S,
    deadline: tokio::time::Instant,
) -> impl futures_util::Stream<Item = Result<Bytes, axum::BoxError>>
where
    S: futures_util::Stream<Item = Result<Bytes, E>>,
    E: Into<axum::BoxError>,
{
    futures_util::stream::unfold(Some(Box::pin(body)), move |body| async move {
        let mut body = body?;
        // A timeout alone would let a body that is always ready run past the deadline.
        let next = if tokio::time::Instant::now() < deadline {
            tokio::time::timeout_at(deadline, body.next()).await.ok()
        } else {
            None
        };
        match next {
            Some(chunk) => Some((chunk?.map_err(Into::into), Some(body))),
            None => Some((Err(WINDOW_CLOSED_MESSAGE.into()), None)),
        }
    })
}

async fn forward_upstream(
    state: Arc<AppState>,
    guard: InFlightGuard,
    parts: Parts,
    body: UpstreamBody,
) -> Response {
    let deadline = state
        .window
        .as_ref()
        .map(|window| tokio::time::Instant::now() + window.time_left());
    let sending = state.send_upstream(&parts, body, false);
    let sent = match deadline {
        Some(deadline) => match tokio::time::timeout_at(deadline, sending).await {
            Ok(sent) => sent,
            Err(_) => return unavailable(WINDOW_CLOSED_MESSAGE),
        },
        None => sending.await,
    };
    let upstream_resp = match sent {
        Ok(resp) => resp,
        Err(UpstreamSendError {
            error,
            client_body_failed,
        }) => {
            warn!(error = %error, "Upstream request failed");
            if !error.is_builder() && !client_body_failed {
                state.mark_uncertain_if_running().await;
            }
            return (StatusCode::BAD_GATEWAY, "Upstream request failed").into_response();
        }
    };

    if state.ux.strict
        && matches!(
            upstream_resp.status(),
            StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
        )
    {
        state.mark_uncertain_if_running().await;
        return unavailable(UPSTREAM_REFUSED_MESSAGE);
    }

    let mut response_headers = upstream_resp.headers().clone();
    strip_hop_by_hop(&mut response_headers);
    let mut resp_builder = Response::builder().status(upstream_resp.status());
    for (key, value) in &response_headers {
        resp_builder = resp_builder.header(key, value);
    }

    let stream = upstream_resp
        .bytes_stream()
        .then({
            let state = Arc::clone(&state);
            move |chunk| {
                let state = Arc::clone(&state);
                async move {
                    if chunk.is_err() {
                        state.mark_uncertain_if_running().await;
                    }
                    chunk
                }
            }
        })
        .inspect(move |_| {
            let _ = &guard;
        });
    let body = match deadline {
        Some(deadline) => Body::from_stream(cut_at(stream, deadline)),
        None => Body::from_stream(stream),
    };
    resp_builder
        .body(body)
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

/// Keeps chat-completion streams alive through cold starts, then relays upstream events.
fn stream_cold_start(
    state: Arc<AppState>,
    guard: InFlightGuard,
    parts: Parts,
    body: Bytes,
    model: String,
) -> Response {
    let (tx, rx) = mpsc::channel(STATUS_CHANNEL_DEPTH);
    let cancellation = tx.clone();
    tokio::spawn(async move {
        let _guard = guard;
        tokio::select! {
            biased;
            _ = cancellation.closed() => {}
            _ = relay_after_cold_start(&state, &parts, body, &model, tx) => {}
        }
    });

    let events = futures_util::stream::unfold(rx, |mut rx| async move {
        rx.recv()
            .await
            .map(|chunk| (Ok::<Bytes, std::convert::Infallible>(chunk), rx))
    });
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "text/event-stream")
        .header(header::CACHE_CONTROL, "no-cache")
        .header("x-accel-buffering", "no")
        .body(Body::from_stream(events))
        .unwrap_or_else(|_| StatusCode::INTERNAL_SERVER_ERROR.into_response())
}

async fn relay_after_cold_start(
    state: &Arc<AppState>,
    parts: &Parts,
    body: Bytes,
    model: &str,
    tx: mpsc::Sender<Bytes>,
) {
    let id = sse::new_stream_id();
    let requested_at = Instant::now();
    let mut tracker = StatusTracker::new();
    let mut seq = 0_u64;
    let mut ticker = tokio::time::interval(state.ux.status_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

    let wake = state.ensure_awake();
    tokio::pin!(wake);
    let woke = loop {
        tokio::select! {
            biased;
            _ = tx.closed() => return,
            result = &mut wake => break result,
            _ = ticker.tick() => {
                let progress = state.progress_snapshot();
                let lifecycle = state.lifecycle_label().await;
                let elapsed = progress.began.unwrap_or(requested_at).elapsed();
                let text = tracker.next_text(lifecycle, progress.phase, elapsed);
                if tx.send(sse::status_chunk(&id, model, seq, &text)).await.is_err() {
                    return;
                }
                seq += 1;
            }
        }
    };

    if let Err(err) = woke {
        if fallback_eligible(&err) {
            if let Some(attempt) = state.send_fallback(parts, &body).await {
                relay_fallback(&id, model, seq, &err, attempt, &tx).await;
                return;
            }
        }
        error!(error = %err, "Request unavailable");
        let _ = tx
            .send(sse::error_events(&sse::public_cold_start_error(&err)))
            .await;
        return;
    }

    let elapsed = state
        .progress_snapshot()
        .began
        .unwrap_or(requested_at)
        .elapsed();
    let ready = format!(
        "{}\n\n",
        tracker.next_text(LifecycleLabel::Running, ColdStartPhase::Ready, elapsed)
    );
    if tx
        .send(sse::status_chunk(&id, model, seq, &ready))
        .await
        .is_err()
    {
        return;
    }

    let upstream = match state
        .send_upstream(parts, UpstreamBody::Buffered(body), true)
        .await
    {
        Ok(resp) => resp,
        Err(err) => {
            warn!(error = %err.error, "Upstream request failed after cold start");
            if !err.error.is_builder() && !err.client_body_failed {
                state.mark_uncertain_if_running().await;
            }
            let _ = tx
                .send(sse::error_events(
                    "upstream request failed after cold start",
                ))
                .await;
            return;
        }
    };
    let status = upstream.status();
    if !status.is_success() {
        let text = match upstream.text().await {
            Ok(text) => text,
            Err(err) => {
                warn!(error = %err, "Upstream error response failed");
                state.mark_uncertain_if_running().await;
                let _ = tx
                    .send(sse::error_events("upstream error response interrupted"))
                    .await;
                return;
            }
        };
        let message = sse::upstream_error_message(status.as_u16(), &text);
        let _ = tx.send(sse::error_events(&message)).await;
        return;
    }

    let mut chunks = upstream.bytes_stream();
    loop {
        tokio::select! {
            biased;
            _ = tx.closed() => return,
            next = chunks.next() => match next {
                Some(Ok(chunk)) => {
                    if tx.send(chunk).await.is_err() {
                        return;
                    }
                }
                Some(Err(err)) => {
                    warn!(error = %err, "Upstream stream failed");
                    state.mark_uncertain_if_running().await;
                    let _ = tx.send(sse::error_events("upstream stream interrupted")).await;
                    return;
                }
                None => return,
            }
        }
    }
}

#[cfg(test)]
mod tests;
#[cfg(test)]
mod ux_tests;
