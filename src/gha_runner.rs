//! One Runpod pod per queued GitHub Actions job: create, run one job, delete.

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use std::path::PathBuf;
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tracing::{error, info, warn};

use crate::cloud::CloudError;

pub const GITHUB_API: &str = "https://api.github.com";
pub const RUNPOD_API: &str = "https://api.runpod.io";
const DAY: u64 = 86_400;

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
    pub disk_gb: u32,
    pub max_pods: usize,
    pub max_job_secs: u64,
    pub max_hourly_usd: f64,
    pub daily_limit_usd: f64,
    pub state_file: PathBuf,
    pub poll_secs: u64,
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
struct Pod {
    id: String,
    name: String,
    #[serde(default)]
    status: String,
    #[serde(default)]
    cost: f64,
}

pub struct GhaRunner {
    config: Config,
    client: reqwest::Client,
    usage: Vec<Usage>,
}

impl GhaRunner {
    pub fn new(config: Config) -> Result<Self, Box<dyn std::error::Error>> {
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
        })
    }

    fn save(&self) -> std::io::Result<()> {
        todo!()
    }

    pub async fn tick(&mut self, _now: u64) -> Result<Tick, CloudError> {
        todo!()
    }
}

pub async fn run(config: Config) -> Result<(), Box<dyn std::error::Error>> {
    let poll = Duration::from_secs(config.poll_secs);
    let mut runner = GhaRunner::new(config)?;
    loop {
        let now = SystemTime::now().duration_since(UNIX_EPOCH)?.as_secs();
        if let Err(e) = runner.tick(now).await {
            error!(error = %e, "runner check failed; retrying");
        }
        tokio::time::sleep(poll).await;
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
        cost: f64,
    }
    type Shared = Arc<Mutex<Cloud>>;

    async fn serve(cloud: Shared) -> String {
        let app = Router::new()
            .route(
                "/repos/o/r/actions/runs",
                get(|| async { Json(json!({"workflow_runs": [{"id": 1}]})) }),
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
                "/repos/o/r/actions/runners/9",
                delete(|State(c): State<Shared>| async move {
                    c.lock().unwrap().runners_deleted += 1;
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
                        let pod = json!({
                            "id": format!("pod{}", c.created.len()),
                            "name": body["name"], "status": "PROVISIONING", "cost": c.cost
                        });
                        c.created.push(body);
                        c.pods.push(pod.clone());
                        (StatusCode::CREATED, Json(pod))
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
            github_token: "t".into(),
            repo: "o/r".into(),
            label: "heavy".into(),
            runpod_api: base,
            runpod_key: "k".into(),
            image: "runner:1".into(),
            compute: vec![parse_compute("cpu3g:8").unwrap()],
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
            cost: 0.32,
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
    async fn a_busy_pod_does_not_serve_the_next_queued_job() {
        let cloud = cloud(vec![job("in_progress", "heavy"), job("queued", "heavy")]);
        cloud.lock().unwrap().pods =
            vec![json!({"id": "a", "name": format!("gha-heavy-{NOW}-0"), "status": "RUNNING"})];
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
        cloud.lock().unwrap().pods = vec![
            json!({"id": "old", "name": format!("gha-heavy-{}-0", NOW - 4300), "status": "RUNNING"}),
            json!({"id": "done", "name": format!("gha-heavy-{NOW}-0"), "status": "EXITED"}),
            json!({"id": "fresh", "name": format!("gha-heavy-{NOW}-1"), "status": "RUNNING"}),
            json!({"id": "someone", "name": "bielik-one-ratchet", "status": "EXITED"}),
            json!({"id": "gpu", "name": format!("gha-heavy-gpu-{}-0", NOW - 9999), "status": "RUNNING"}),
        ];
        let mut runner = runner(&cloud, "sweep").await;
        assert_eq!(runner.tick(NOW).await.unwrap().deleted, ["old", "done"]);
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
        let mut restarted = GhaRunner::new(first.config.clone()).unwrap();

        assert_eq!(restarted.tick(NOW + 7300).await.unwrap(), Tick::default());
        assert_eq!(restarted.tick(NOW + DAY).await.unwrap().created.len(), 1);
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
    async fn a_pod_above_the_price_limit_is_deleted_at_once() {
        let cloud = cloud(vec![job("queued", "heavy")]);
        cloud.lock().unwrap().cost = 0.9;
        let mut runner = runner(&cloud, "price").await;
        assert!(runner.tick(NOW).await.is_err());
        let c = cloud.lock().unwrap();
        assert_eq!((c.deleted.len(), c.runners_deleted), (1, 1));
    }
}
