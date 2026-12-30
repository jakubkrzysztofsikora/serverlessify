//! One Runpod pod per queued GitHub Actions job: create, run one job, delete.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::cell::Cell;
use std::collections::HashSet;
use std::fs::File;
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

use crate::cloud::CloudError;
use crate::durable::{replace_file, with_suffix};

pub const GITHUB_API: &str = "https://api.github.com";
pub const RUNPOD_API: &str = "https://api.runpod.io";
const DAY: u64 = 86_400;
/// The pod ends its own job at the limit; the controller deletes it this much later.
const GRACE_SECS: u64 = 600;
/// A pod without a job this long after its creation will not get one.
const IDLE_SECS: u64 = 900;
/// Pause after GitHub or Runpod refuses requests.
const REFUSED_SECS: u64 = 300;
/// Someone is told when waiting jobs get no pod for this long.
const ALERT_SECS: u64 = 900;
const PAGE: usize = 100;
const START_RUNNER: &str =
    "jit=$RUNNER_JIT_CONFIG; unset RUNNER_JIT_CONFIG; exec ./run.sh --jitconfig \"$jit\"";

type Result<T, E = Box<dyn std::error::Error>> = std::result::Result<T, E>;

#[derive(Clone, Debug)]
pub struct Config {
    pub github_api: String,
    pub github_token: String,
    pub repo: String,
    pub label: String,
    pub runpod_api: String,
    pub runpod_key: String,
    pub image: String,
    /// Compute requests tried in order until Runpod can place one.
    pub compute: Vec<Value>,
    /// Runpod data centers a pod may start in; empty means any.
    pub data_centers: Vec<String>,
    pub disk_gb: u32,
    pub max_pods: usize,
    pub max_job_secs: u64,
    pub max_hourly_usd: f64,
    pub daily_limit_usd: f64,
    pub state_file: PathBuf,
    pub poll_secs: u64,
    /// Receives `{"text": "..."}` when waiting jobs get no pod. May hold a secret.
    pub alert_url: Option<String>,
}

/// `cpu3g:8` or a GPU name such as `NVIDIA L4`.
pub fn parse_compute(value: &str) -> Result<Value, String> {
    if let Some((id, count)) = value.split_once(':') {
        let count: u32 = count
            .parse()
            .map_err(|_| format!("invalid vCPU count in {value}"))?;
        return Ok(json!({"cpu": {"id": id, "vcpuCount": count}}));
    }
    Ok(json!({"gpu": {"id": value, "count": 1}}))
}

#[derive(Debug, Default, PartialEq)]
pub struct Tick {
    pub created: Vec<String>,
    pub deleted: Vec<String>,
    /// Why jobs wait although no pod runs.
    pub blocked: Option<&'static str>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
struct Usage {
    pod: String,
    started: u64,
    ended: Option<u64>,
    hourly_usd: f64,
}

#[derive(Deserialize)]
struct Pods {
    pods: Vec<Pod>,
    pagination: Pagination,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Pagination {
    has_next_page: bool,
}

#[derive(Deserialize)]
struct Runs {
    workflow_runs: Vec<Run>,
}

#[derive(Deserialize)]
struct Run {
    id: u64,
}

#[derive(Deserialize)]
struct Jobs {
    jobs: Vec<Job>,
}

#[derive(Deserialize)]
struct Job {
    status: String,
    labels: Vec<String>,
    runner_name: Option<String>,
}

#[derive(Deserialize)]
struct Jit {
    runner: Run,
    encoded_jit_config: String,
}

#[derive(Deserialize)]
struct Pod {
    id: String,
    name: String,
    #[serde(default)]
    status: String,
    cost: Option<f64>,
}

#[derive(Deserialize)]
struct Runners {
    runners: Vec<Run>,
}

pub struct GhaRunner {
    config: Config,
    client: reqwest::Client,
    usage: Vec<Usage>,
    github_requests: Cell<u64>,
    stuck_since: Option<u64>,
    alerted: bool,
    _lock: File,
}

impl GhaRunner {
    pub fn new(config: Config) -> Result<Self> {
        let lock = File::create(with_suffix(&config.state_file, ".lock"))?;
        lock.try_lock()
            .map_err(|e| format!("another controller uses this state file: {e}"))?;
        let usage = match std::fs::read(&config.state_file) {
            Ok(bytes) => serde_json::from_slice(&bytes)?,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => Vec::new(),
            Err(e) => return Err(e.into()),
        };
        Ok(Self {
            config,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(60))
                .user_agent("serverlessify")
                .build()?,
            usage,
            github_requests: Cell::new(0),
            stuck_since: None,
            alerted: false,
            _lock: lock,
        })
    }

    fn save(&self) -> Result<()> {
        replace_file(&self.config.state_file, &serde_json::to_vec(&self.usage)?)?;
        Ok(())
    }

    fn github(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        let url = format!(
            "{}/repos/{}/actions/{path}",
            self.config.github_api, self.config.repo
        );
        self.github_requests.set(self.github_requests.get() + 1);
        self.client
            .request(method, url)
            .bearer_auth(&self.config.github_token)
            .header("X-GitHub-Api-Version", "2022-11-28")
    }

    fn runpod(&self, method: reqwest::Method, path: &str) -> reqwest::RequestBuilder {
        self.client
            .request(method, format!("{}/v2/pods{path}", self.config.runpod_api))
            .bearer_auth(&self.config.runpod_key)
    }

    fn prefix(&self) -> String {
        format!(
            "gha-{}-{}-",
            self.config.repo.replace('/', "-"),
            self.config.label
        )
    }

    fn started(&self, pod: &Pod) -> Option<u64> {
        let rest = pod.name.strip_prefix(&self.prefix())?;
        let (started, index) = rest.split_once('-')?;
        index.parse::<u32>().ok()?;
        started.parse().ok()
    }

    async fn own_pods(&self) -> Result<Vec<(Pod, u64)>> {
        let list: Pods = send(self.runpod(reqwest::Method::GET, ""))
            .await?
            .json()
            .await?;
        if list.pagination.has_next_page {
            return Err("more pods than one page; refusing to guess".into());
        }
        Ok(list
            .pods
            .into_iter()
            .filter(|pod| pod.status != "TERMINATED")
            .filter_map(|pod| self.started(&pod).map(|started| (pod, started)))
            .collect())
    }

    /// Jobs for our runners: how many wait, and the runner name of each one that runs.
    async fn jobs(&self) -> Result<(usize, HashSet<String>)> {
        let mut runs = HashSet::new();
        for status in ["queued", "in_progress"] {
            for page in 1.. {
                let path = format!("runs?status={status}&per_page={PAGE}&page={page}");
                let found: Runs = send(self.github(reqwest::Method::GET, &path))
                    .await?
                    .json()
                    .await?;
                let last = found.workflow_runs.len() < PAGE;
                runs.extend(found.workflow_runs.into_iter().map(|run| run.id));
                if last {
                    break;
                }
            }
        }
        let (mut queued, mut running) = (0, HashSet::new());
        for run in runs {
            for page in 1.. {
                let path = format!("runs/{run}/jobs?per_page={PAGE}&page={page}");
                let found: Jobs = send(self.github(reqwest::Method::GET, &path))
                    .await?
                    .json()
                    .await?;
                let last = found.jobs.len() < PAGE;
                for job in found.jobs {
                    match job.status.as_str() {
                        // GitHub gives a job only to a runner that has all of its labels.
                        "queued" if job.labels == [self.config.label.as_str()] => queued += 1,
                        "in_progress" => running.extend(job.runner_name),
                        _ => {}
                    }
                }
                if last {
                    break;
                }
            }
        }
        Ok((queued, running))
    }

    /// Takes a waiting runner out of GitHub. GitHub refuses while the runner has a job.
    async fn retire_runner(&self, name: &str) -> Result<()> {
        let found: Runners = send(self.github(reqwest::Method::GET, &format!("runners?name={name}")))
            .await?
            .json()
            .await?;
        for runner in found.runners {
            self.delete_runner(runner.id).await?;
        }
        Ok(())
    }

    async fn delete_runner(&self, id: u64) -> Result<()> {
        gone(send(self.github(reqwest::Method::DELETE, &format!("runners/{id}"))).await)
    }

    fn hourly_usd(&self, pod: &Pod) -> f64 {
        pod.cost
            .filter(|cost| *cost > 0.0)
            .unwrap_or(self.config.max_hourly_usd)
    }

    /// Today's spending so far plus the longest possible rest of every live pod.
    fn committed_usd(&self, now: u64) -> f64 {
        let midnight = now - now % DAY;
        let lifetime = self.config.max_job_secs + GRACE_SECS;
        self.usage
            .iter()
            .map(|usage| {
                let end = usage.ended.unwrap_or(now.max(usage.started + lifetime));
                end.saturating_sub(usage.started.max(midnight)) as f64 / 3600.0 * usage.hourly_usd
            })
            .sum()
    }

    async fn delete_pod(&self, id: &str) -> Result<()> {
        gone(send(self.runpod(reqwest::Method::DELETE, &format!("/{id}"))).await)
    }

    pub async fn tick(&mut self, now: u64) -> Result<Tick> {
        let mut tick = Tick::default();
        let mut live: Vec<Pod> = Vec::new();
        let jobs = self.jobs().await;
        for (pod, started) in self.own_pods().await? {
            let age = now.saturating_sub(started);
            let mut done = age > self.config.max_job_secs + GRACE_SECS || pod.status == "EXITED";
            if let Ok((_, running)) = &jobs {
                if !done && age > IDLE_SECS && !running.contains(&pod.name) {
                    match self.retire_runner(&pod.name).await {
                        Ok(()) => done = true,
                        Err(e) => info!(pod = %pod.id, error = %e, "pod kept; its runner may be busy"),
                    }
                }
            }
            if done {
                match self.delete_pod(&pod.id).await {
                    Ok(()) => {
                        info!(pod = %pod.id, age, "deleted pod");
                        tick.deleted.push(pod.id);
                        continue;
                    }
                    Err(e) => warn!(pod = %pod.id, error = %e, "pod not deleted; retrying"),
                }
            }
            let hourly_usd = self.hourly_usd(&pod);
            match self.usage.iter_mut().find(|usage| usage.pod == pod.id) {
                Some(usage) => {
                    usage.ended = None;
                    usage.hourly_usd = hourly_usd;
                }
                None => self.usage.push(Usage {
                    pod: pod.id.clone(),
                    started,
                    ended: None,
                    hourly_usd,
                }),
            }
            live.push(pod);
        }
        for usage in &mut self.usage {
            if usage.ended.is_none() && !live.iter().any(|pod| pod.id == usage.pod) {
                usage.ended = Some(now);
            }
        }
        let midnight = now - now % DAY;
        self.usage
            .retain(|usage| usage.ended.map_or(true, |ended| ended > midnight));
        self.save()?;

        let (queued, running) = jobs?;
        let waiting = live
            .iter()
            .filter(|pod| !running.contains(&pod.name))
            .count();
        let wanted = queued
            .saturating_sub(waiting)
            .min(self.config.max_pods.saturating_sub(live.len()));
        let longest =
            (self.config.max_job_secs + GRACE_SECS) as f64 / 3600.0 * self.config.max_hourly_usd;
        for index in 0..wanted {
            let committed = self.committed_usd(now);
            if committed + longest > self.config.daily_limit_usd {
                warn!(queued, committed, "daily limit reached; jobs wait");
                if live.is_empty() && tick.created.is_empty() {
                    tick.blocked = Some("the daily spending limit is reached");
                }
                break;
            }
            tick.created.push(self.create(now, index).await?);
        }
        Ok(tick)
    }

    /// Sends one message per blockage, once it has lasted long enough.
    async fn alert(&mut self, now: u64, problem: Option<String>) {
        let Some(problem) = problem else {
            self.stuck_since = None;
            self.alerted = false;
            return;
        };
        let since = *self.stuck_since.get_or_insert(now);
        let Some(url) = &self.config.alert_url else {
            return;
        };
        if self.alerted || now.saturating_sub(since) < ALERT_SECS {
            return;
        }
        let text = format!(
            "{}: new jobs for `{}` have been stuck for {} minutes: {problem}",
            self.config.repo,
            self.config.label,
            (now - since) / 60
        );
        let sent = self.client.post(url).json(&json!({"text": text})).send();
        match sent.await.and_then(|r| r.error_for_status()) {
            Ok(_) => self.alerted = true,
            Err(e) => warn!(error = %e.without_url(), "alert not sent; retrying"),
        }
    }

    async fn create(&mut self, now: u64, index: usize) -> Result<String> {
        let name = format!("{}{now}-{index}", self.prefix());
        let jit: Jit = send(
            self.github(reqwest::Method::POST, "runners/generate-jitconfig")
                .json(&json!({
                    "name": name, "runner_group_id": 1,
                    "labels": [self.config.label], "work_folder": "_work"
                })),
        )
        .await?
        .json()
        .await?;
        let result = self.place(&name, &jit.encoded_jit_config, now).await;
        if result.is_err() {
            if let Err(e) = self.delete_runner(jit.runner.id).await {
                warn!(runner = name, error = %e, "unused runner not removed from GitHub");
            }
        }
        result
    }

    async fn place(&mut self, name: &str, jit: &str, now: u64) -> Result<String> {
        let mut last: Result<String> = Err("no compute configured".into());
        for compute in &self.config.compute {
            let mut body = json!({
                "name": name,
                "image": self.config.image,
                "cloud": "SECURE",
                "disk": self.config.disk_gb,
                "env": {"RUNNER_JIT_CONFIG": jit},
                "entrypoint": [
                    "timeout", "--signal=INT", "--kill-after=60",
                    self.config.max_job_secs.to_string(), "bash", "-c", START_RUNNER
                ],
                "restarts": {"policy": "NEVER", "terminateOnExit": true},
            });
            if !self.config.data_centers.is_empty() {
                body["dataCenterIds"] = json!(self.config.data_centers);
            }
            for (key, value) in compute.as_object().into_iter().flatten() {
                body[key] = value.clone();
            }
            let pod: Pod = match send(self.runpod(reqwest::Method::POST, "").json(&body)).await {
                Ok(response) => response.json().await?,
                Err(e @ CloudError::Api { status: 400 | 403, .. }) => {
                    warn!(%compute, error = %e, "compute not available");
                    last = Err(e.into());
                    continue;
                }
                Err(e) => return Err(e.into()),
            };
            let hourly_usd = self.hourly_usd(&pod);
            self.usage.push(Usage {
                pod: pod.id.clone(),
                started: now,
                ended: None,
                hourly_usd,
            });
            self.save()?;
            if hourly_usd > self.config.max_hourly_usd {
                self.delete_pod(&pod.id).await?;
                last = Err(format!("pod costs {hourly_usd} USD per hour, above the limit").into());
                continue;
            }
            info!(pod = %pod.id, name, hourly_usd, "created pod");
            return Ok(pod.id);
        }
        last
    }
}

async fn send(request: reqwest::RequestBuilder) -> Result<reqwest::Response, CloudError> {
    let response = request.send().await?;
    if response.status().is_success() {
        return Ok(response);
    }
    Err(CloudError::Api {
        status: response.status().as_u16(),
        body: response.text().await.unwrap_or_default(),
    })
}

fn gone(result: Result<reqwest::Response, CloudError>) -> Result<()> {
    match result {
        Ok(_) | Err(CloudError::Api { status: 404, .. }) => Ok(()),
        Err(e) => Err(e.into()),
    }
}

pub async fn run(config: Config) -> Result<()> {
    let poll_secs = config.poll_secs;
    let mut runner = GhaRunner::new(config)?;
    loop {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        // One request per second at most keeps us below GitHub's 5,000 per hour.
        let mut pause = 0;
        let problem = match runner.tick(now).await {
            Ok(tick) => tick.blocked.map(str::to_owned),
            Err(e) => {
                error!(error = %e, "runner check failed; retrying");
                if let Some(CloudError::Api { status: 403 | 429, .. }) = e.downcast_ref() {
                    pause = REFUSED_SECS;
                }
                Some(e.to_string().chars().take(300).collect())
            }
        };
        runner.alert(now, problem).await;
        pause = pause.max(poll_secs).max(runner.github_requests.take());
        tokio::time::sleep(Duration::from_secs(pause)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::extract::{Path, State};
    use axum::http::StatusCode;
    use axum::routing::{delete, get, post};
    use axum::{Json, Router};
    use std::sync::{Arc, Mutex};

    const NOW: u64 = 1_800_000_000;

    #[derive(Default)]
    struct Cloud {
        jobs: Vec<Value>,
        pods: Vec<Value>,
        created: Vec<Value>,
        deleted: Vec<String>,
        runners_deleted: usize,
        no_capacity_for: Option<&'static str>,
        cost: Option<f64>,
        dear: Option<&'static str>,
        busy: bool,
        github_down: bool,
        reply_lost: bool,
        alerts: Vec<String>,
        alerts_refused: bool,
    }
    type Shared = Arc<Mutex<Cloud>>;

    async fn serve(cloud: Shared) -> String {
        let app = Router::new()
            .route(
                "/repos/o/r/actions/runs",
                get(|State(c): State<Shared>| async move {
                    if c.lock().unwrap().github_down {
                        return Err(StatusCode::BAD_GATEWAY);
                    }
                    Ok(Json(json!({"workflow_runs": [{"id": 1}]})))
                }),
            )
            .route(
                "/repos/o/r/actions/runs/1/jobs",
                get(|State(c): State<Shared>| async move {
                    Json(json!({"jobs": c.lock().unwrap().jobs}))
                }),
            )
            .route(
                "/repos/o/r/actions/runners/generate-jitconfig",
                post(|| async {
                    (
                        StatusCode::CREATED,
                        Json(json!({"runner": {"id": 9}, "encoded_jit_config": "one-time"})),
                    )
                }),
            )
            .route(
                "/repos/o/r/actions/runners",
                get(|| async { Json(json!({"runners": [{"id": 9}]})) }),
            )
            .route(
                "/repos/o/r/actions/runners/9",
                delete(|State(c): State<Shared>| async move {
                    let mut c = c.lock().unwrap();
                    if c.busy {
                        return StatusCode::UNPROCESSABLE_ENTITY;
                    }
                    c.runners_deleted += 1;
                    StatusCode::NO_CONTENT
                }),
            )
            .route(
                "/v2/pods",
                get(|State(c): State<Shared>| async move {
                    Json(json!({
                        "pods": c.lock().unwrap().pods,
                        "pagination": {"hasNextPage": false, "nextCursor": null}
                    }))
                })
                .post(
                    |State(c): State<Shared>, Json(body): Json<Value>| async move {
                        let mut c = c.lock().unwrap();
                        if c.no_capacity_for.is_some()
                            && body["gpu"]["id"].as_str() == c.no_capacity_for
                        {
                            return (StatusCode::BAD_REQUEST, Json(json!({"detail": "none"})));
                        }
                        let dear = c.dear.is_some() && body["gpu"]["id"].as_str() == c.dear;
                        let pod = json!({
                            "id": format!("pod{}", c.created.len()),
                            "name": body["name"], "status": "PROVISIONING",
                            "cost": if dear { Some(0.9) } else { c.cost }
                        });
                        c.created.push(body);
                        c.pods.push(pod.clone());
                        if c.reply_lost {
                            return (StatusCode::GATEWAY_TIMEOUT, Json(json!({})));
                        }
                        (StatusCode::CREATED, Json(pod))
                    },
                ),
            )
            .route(
                "/alert",
                post(
                    |State(c): State<Shared>, Json(body): Json<Value>| async move {
                        let mut c = c.lock().unwrap();
                        if c.alerts_refused {
                            return StatusCode::BAD_GATEWAY;
                        }
                        c.alerts.push(body["text"].as_str().unwrap().to_owned());
                        StatusCode::OK
                    },
                ),
            )
            .route(
                "/v2/pods/:id",
                delete(
                    |State(c): State<Shared>, Path(id): Path<String>| async move {
                        let mut c = c.lock().unwrap();
                        c.pods.retain(|pod| pod["id"] != id.as_str());
                        c.deleted.push(id);
                        StatusCode::NO_CONTENT
                    },
                ),
            )
            .with_state(cloud);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    fn pod(id: &str, age: u64) -> Value {
        json!({
            "id": id, "name": format!("gha-o-r-heavy-{}-0", NOW - age),
            "status": "RUNNING", "cost": 0.32
        })
    }

    fn running(pod: &Value) -> Value {
        json!({"status": "in_progress", "labels": ["heavy"], "runner_name": pod["name"]})
    }

    fn job(status: &str, label: &str) -> Value {
        json!({"status": status, "labels": [label]})
    }

    async fn runner(cloud: &Shared, test: &str) -> GhaRunner {
        let base = serve(cloud.clone()).await;
        let state_file = std::env::temp_dir().join(format!(
            "serverlessify-gha-{}-{test}.json",
            std::process::id()
        ));
        let _ = std::fs::remove_file(&state_file);
        GhaRunner::new(Config {
            github_api: base.clone(),
            alert_url: Some(format!("{base}/alert")),
            github_token: "t".into(),
            repo: "o/r".into(),
            label: "heavy".into(),
            runpod_api: base,
            runpod_key: "k".into(),
            image: "runner:1".into(),
            compute: vec![parse_compute("cpu3g:8").unwrap()],
            data_centers: Vec::new(),
            disk_gb: 40,
            max_pods: 2,
            max_job_secs: 3600,
            max_hourly_usd: 0.5,
            daily_limit_usd: 1.0,
            state_file,
            poll_secs: 30,
        })
        .unwrap()
    }

    fn cloud(jobs: Vec<Value>) -> Shared {
        Arc::new(Mutex::new(Cloud {
            jobs,
            cost: Some(0.32),
            ..Cloud::default()
        }))
    }

    #[tokio::test]
    async fn queued_job_gets_one_pod_that_deletes_itself() {
        let cloud = cloud(vec![job("queued", "heavy"), job("queued", "other")]);
        let mut runner = runner(&cloud, "one").await;

        assert_eq!(runner.tick(NOW).await.unwrap().created, ["pod0"]);
        assert_eq!(runner.tick(NOW + 30).await.unwrap(), Tick::default());

        let c = cloud.lock().unwrap();
        let body = &c.created[0];
        assert_eq!(body["cloud"], "SECURE");
        assert_eq!(body["cpu"], json!({"id": "cpu3g", "vcpuCount": 8}));
        assert_eq!(
            body["restarts"],
            json!({"policy": "NEVER", "terminateOnExit": true})
        );
        assert_eq!(body["env"]["RUNNER_JIT_CONFIG"], "one-time");
        assert!(body["entrypoint"].to_string().contains("timeout"));
        assert!(!body.to_string().contains("\"t\"") && !body.to_string().contains("\"k\""));
    }

    #[tokio::test]
    async fn pods_start_only_in_the_chosen_data_centers() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        let mut runner = runner(&cloud, "region").await;
        runner.config.data_centers = vec!["EU-RO-1".into(), "EU-CZ-1".into()];
        runner.tick(NOW).await.unwrap();
        let c = cloud.lock().unwrap();
        assert_eq!(c.created[0]["dataCenterIds"], json!(["EU-RO-1", "EU-CZ-1"]));
    }

    #[tokio::test]
    async fn a_busy_pod_does_not_serve_the_next_queued_job() {
        let cloud = cloud(vec![running(&pod("a", 0)), job("queued", "heavy")]);
        cloud.lock().unwrap().pods = vec![pod("a", 0)];
        let mut runner = runner(&cloud, "busy").await;
        assert_eq!(runner.tick(NOW).await.unwrap().created.len(), 1);
    }

    #[tokio::test]
    async fn pods_never_exceed_the_limit() {
        let cloud = cloud(vec![job("queued", "heavy"); 5]);
        let mut runner = runner(&cloud, "limit").await;
        assert_eq!(runner.tick(NOW).await.unwrap().created.len(), 2);
    }

    #[tokio::test]
    async fn overdue_and_finished_pods_go_but_foreign_pods_stay() {
        let cloud = cloud(vec![]);
        let mut done = pod("done", 0);
        done["status"] = "EXITED".into();
        let mut other_repo = pod("other-repo", 9999);
        other_repo["name"] = format!("gha-o-other-heavy-{}-0", NOW - 9999).into();
        let mut other_label = pod("other-label", 9999);
        other_label["name"] = format!("gha-o-r-heavy-gpu-{}-0", NOW - 9999).into();
        cloud.lock().unwrap().pods = vec![
            pod("old", 4300),
            done,
            pod("fresh", 0),
            other_repo,
            other_label,
            json!({"id": "someone", "name": "bielik-one-ratchet", "status": "EXITED"}),
        ];
        let mut runner = runner(&cloud, "sweep").await;
        assert_eq!(runner.tick(NOW).await.unwrap().deleted, ["old", "done"]);
    }

    #[tokio::test]
    async fn a_pod_whose_job_was_cancelled_does_not_wait_for_the_time_limit() {
        let cloud = cloud(vec![running(&pod("busy", 1200)), job("queued", "heavy")]);
        cloud.lock().unwrap().pods = vec![pod("busy", 1200), pod("idle", 1000), pod("booting", 60)];
        let mut runner = runner(&cloud, "idle").await;
        assert_eq!(runner.tick(NOW).await.unwrap().deleted, ["idle"]);
    }

    #[tokio::test]
    async fn daily_limit_survives_a_restart_and_ends_with_the_day() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        let mut first = runner(&cloud, "daily").await;
        first.usage = vec![Usage {
            pod: "x".into(),
            started: NOW,
            ended: Some(NOW + 7200),
            hourly_usd: 0.3,
        }];
        first.save().unwrap();
        let config = first.config.clone();
        drop(first);
        let mut restarted = GhaRunner::new(config).unwrap();

        let tick = restarted.tick(NOW + 7300).await.unwrap();
        assert!(tick.created.is_empty());
        assert!(tick.blocked.unwrap().contains("daily"));
        let tick = restarted.tick(NOW + DAY).await.unwrap();
        assert_eq!((tick.created.len(), tick.blocked), (1, None));
    }

    #[tokio::test]
    async fn next_gpu_is_tried_when_the_first_has_no_capacity() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        cloud.lock().unwrap().no_capacity_for = Some("NVIDIA L4");
        let mut runner = runner(&cloud, "gpu").await;
        runner.config.compute = vec![
            parse_compute("NVIDIA L4").unwrap(),
            parse_compute("NVIDIA L40").unwrap(),
        ];
        assert_eq!(runner.tick(NOW).await.unwrap().created.len(), 1);
        assert_eq!(cloud.lock().unwrap().created[0]["gpu"]["id"], "NVIDIA L40");
    }

    #[tokio::test]
    async fn no_capacity_at_all_leaves_no_runner_behind() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        cloud.lock().unwrap().no_capacity_for = Some("NVIDIA L4");
        let mut runner = runner(&cloud, "none").await;
        runner.config.compute = vec![parse_compute("NVIDIA L4").unwrap()];
        assert!(runner.tick(NOW).await.is_err());
        assert_eq!(cloud.lock().unwrap().runners_deleted, 1);
    }

    #[tokio::test]
    async fn a_pod_that_just_took_a_job_is_not_idle() {
        let cloud = cloud(vec![]);
        cloud.lock().unwrap().pods = vec![pod("taken", 1000)];
        cloud.lock().unwrap().busy = true;
        let mut runner = runner(&cloud, "taken").await;
        assert_eq!(runner.tick(NOW).await.unwrap(), Tick::default());
    }

    #[tokio::test]
    async fn overdue_pods_go_even_when_github_is_down() {
        let cloud = cloud(vec![]);
        cloud.lock().unwrap().pods = vec![pod("old", 4300), pod("unknown", 1000)];
        cloud.lock().unwrap().github_down = true;
        let mut runner = runner(&cloud, "down").await;
        assert!(runner.tick(NOW).await.is_err());
        assert_eq!(cloud.lock().unwrap().deleted, ["old"]);
    }

    #[tokio::test]
    async fn a_job_that_needs_more_labels_gets_no_pod() {
        let mut gpu = job("queued", "heavy");
        gpu["labels"] = json!(["heavy", "gpu"]);
        let cloud = cloud(vec![gpu]);
        let mut runner = runner(&cloud, "labels").await;
        assert_eq!(runner.tick(NOW).await.unwrap(), Tick::default());
    }

    #[tokio::test]
    async fn a_job_left_by_a_deleted_pod_does_not_double_the_next_one() {
        let cloud = cloud(vec![running(&pod("gone", 4300)), job("queued", "heavy")]);
        cloud.lock().unwrap().pods = vec![pod("booting", 30)];
        let mut runner = runner(&cloud, "double").await;
        assert_eq!(runner.tick(NOW).await.unwrap(), Tick::default());
    }

    #[tokio::test]
    async fn a_pod_without_a_price_counts_at_the_highest_price() {
        for (cost, test) in [(None, "unpriced"), (Some(0.0), "free")] {
            let cloud = cloud(vec![job("queued", "heavy"); 2]);
            cloud.lock().unwrap().cost = cost;
            let mut runner = runner(&cloud, test).await;
            assert_eq!(runner.tick(NOW).await.unwrap().created.len(), 1);
        }
    }

    #[tokio::test]
    async fn a_pod_missing_from_one_list_is_still_paid_for() {
        let cloud = cloud(vec![running(&pod("a", 600))]);
        let mut runner = runner(&cloud, "gap").await;
        runner.usage = vec![Usage {
            pod: "a".into(),
            started: NOW - 600,
            ended: None,
            hourly_usd: 0.32,
        }];
        runner.tick(NOW).await.unwrap();
        cloud.lock().unwrap().pods = vec![pod("a", 600)];
        runner.tick(NOW + 30).await.unwrap();
        assert_eq!(runner.usage[0].ended, None);
    }

    #[tokio::test]
    async fn a_limit_reached_behind_a_running_pod_is_not_a_blockage() {
        let cloud = cloud(vec![running(&pod("a", 0)), job("queued", "heavy")]);
        cloud.lock().unwrap().pods = vec![pod("a", 0)];
        let mut runner = runner(&cloud, "behind").await;
        runner.config.daily_limit_usd = 0.4;
        assert_eq!(runner.tick(NOW).await.unwrap(), Tick::default());
    }

    #[tokio::test]
    async fn one_alert_is_sent_per_lasting_blockage() {
        let cloud = cloud(vec![]);
        let mut runner = runner(&cloud, "alert").await;
        let stuck = || Some("no money".to_owned());

        runner.alert(NOW, stuck()).await;
        runner.alert(NOW + ALERT_SECS - 1, stuck()).await;
        assert!(cloud.lock().unwrap().alerts.is_empty());

        cloud.lock().unwrap().alerts_refused = true;
        runner.alert(NOW + ALERT_SECS, stuck()).await;
        cloud.lock().unwrap().alerts_refused = false;
        for later in [30, 60] {
            runner.alert(NOW + ALERT_SECS + later, stuck()).await;
        }
        let sent = cloud.lock().unwrap().alerts.clone();
        assert_eq!(sent.len(), 1);
        assert!(sent[0].contains("no money") && sent[0].contains("15 minutes"));

        runner.alert(NOW + 2000, None).await;
        runner.alert(NOW + 2030, stuck()).await;
        runner.alert(NOW + 2030 + ALERT_SECS, stuck()).await;
        assert_eq!(cloud.lock().unwrap().alerts.len(), 2);
    }

    #[tokio::test]
    async fn a_pod_whose_creation_reply_was_lost_is_found_and_paid_for() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        cloud.lock().unwrap().reply_lost = true;
        let mut runner = runner(&cloud, "lost").await;
        assert!(runner.tick(NOW).await.is_err());
        assert_eq!(cloud.lock().unwrap().runners_deleted, 1);

        cloud.lock().unwrap().reply_lost = false;
        assert!(runner.tick(NOW + 30).await.unwrap().created.is_empty());
        assert_eq!(runner.usage[0].pod, "pod0");
        let tick = runner.tick(NOW + IDLE_SECS + 1).await.unwrap();
        assert_eq!(tick.deleted, ["pod0"]);
    }

    #[tokio::test]
    async fn only_one_controller_may_use_a_state_file() {
        let cloud = cloud(vec![]);
        let runner = runner(&cloud, "lock").await;
        assert!(GhaRunner::new(runner.config.clone()).is_err());
    }

    #[tokio::test]
    async fn the_next_compute_is_tried_when_the_first_is_too_dear() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        cloud.lock().unwrap().dear = Some("NVIDIA L4");
        let mut runner = runner(&cloud, "dear").await;
        runner.config.compute = vec![
            parse_compute("NVIDIA L4").unwrap(),
            parse_compute("cpu3g:8").unwrap(),
        ];
        assert_eq!(runner.tick(NOW).await.unwrap().created, ["pod1"]);
        assert_eq!(cloud.lock().unwrap().deleted, ["pod0"]);
    }

    #[tokio::test]
    async fn a_pod_above_the_price_limit_is_deleted_at_once() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        cloud.lock().unwrap().cost = Some(0.9);
        let mut runner = runner(&cloud, "price").await;
        assert!(runner.tick(NOW).await.is_err());
        let c = cloud.lock().unwrap();
        assert_eq!((c.deleted.len(), c.runners_deleted), (1, 1));
    }
}
