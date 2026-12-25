use async_trait::async_trait;
use serde::Deserialize;
use serde_json::{json, Value};
use std::net::IpAddr;
use std::path::PathBuf;
use std::time::Duration;
use tracing::info;

use super::{CloudError, CloudProvider, VmState};

pub const KAGGLE_API_BASE: &str = "https://api.kaggle.com/v1";

#[derive(Clone, Debug)]
pub struct KaggleConfig {
    pub api_base: String,
    pub api_token: String,
    /// Directory holding `kernel-metadata.json` and the code file it names.
    pub kernel_dir: PathBuf,
    /// Endpoint inside the kernel that ends the session; Kaggle's cancel call needs a session id
    /// that its public API never returns.
    pub stop_url: String,
    pub stop_token: String,
    pub session_timeout_secs: u64,
}

pub struct KaggleProvider {
    config: KaggleConfig,
    user: String,
    slug: String,
    client: reqwest::Client,
}

#[derive(Deserialize)]
struct StatusResponse {
    /// Omitted for the enum's zero value, `QUEUED`.
    status: Option<String>,
}

fn read_metadata(kernel_dir: &std::path::Path) -> Result<Value, String> {
    let path = kernel_dir.join("kernel-metadata.json");
    let raw = std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
    serde_json::from_str(&raw).map_err(|e| format!("{}: {e}", path.display()))
}

impl KaggleProvider {
    pub fn new(config: KaggleConfig) -> Result<Self, String> {
        let metadata = read_metadata(&config.kernel_dir)?;
        let (user, slug) = metadata["id"]
            .as_str()
            .and_then(|id| id.split_once('/'))
            .ok_or("kernel-metadata.json needs an id of the form user/slug")?;
        Ok(Self {
            user: user.to_owned(),
            slug: slug.to_owned(),
            config,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("failed to build reqwest client"),
        })
    }

    async fn call(&self, method: &str, body: &Value) -> Result<reqwest::Response, CloudError> {
        let response = self
            .client
            .post(format!(
                "{}/kernels.KernelsApiService/{method}",
                self.config.api_base
            ))
            .bearer_auth(&self.config.api_token)
            .json(body)
            .send()
            .await?;
        ensure_success(response).await
    }

    fn save_request(&self) -> Result<Value, String> {
        let metadata = read_metadata(&self.config.kernel_dir)?;
        let code_file = metadata["code_file"]
            .as_str()
            .ok_or("kernel-metadata.json needs a code_file")?;
        let path = self.config.kernel_dir.join(code_file);
        let text =
            std::fs::read_to_string(&path).map_err(|e| format!("{}: {e}", path.display()))?;
        let list = |key: &str| metadata.get(key).cloned().unwrap_or_else(|| json!([]));
        Ok(json!({
            "slug": metadata["id"],
            "newTitle": metadata["title"],
            "text": text,
            "language": metadata["language"],
            "kernelType": metadata["kernel_type"],
            "isPrivate": metadata["is_private"].as_bool().unwrap_or(true),
            "enableGpu": metadata["enable_gpu"].as_bool().unwrap_or(false),
            "enableInternet": metadata["enable_internet"].as_bool().unwrap_or(false),
            "machineShape": metadata["machine_shape"],
            "datasetDataSources": list("dataset_sources"),
            "competitionDataSources": list("competition_sources"),
            "kernelDataSources": list("kernel_sources"),
            "modelDataSources": list("model_sources"),
            "sessionTimeoutSeconds": self.config.session_timeout_secs,
        }))
    }
}

async fn ensure_success(response: reqwest::Response) -> Result<reqwest::Response, CloudError> {
    if response.status().is_success() {
        return Ok(response);
    }
    Err(CloudError::Api {
        status: response.status().as_u16(),
        body: response.text().await.unwrap_or_default(),
    })
}

/// `SaveKernel` answers 200 even when Kaggle refuses to start the kernel as requested.
fn save_failure(response: &Value) -> Option<String> {
    if let Some(error) = response["error"].as_str().filter(|e| !e.is_empty()) {
        return Some(error.to_owned());
    }
    [
        "invalidDatasetSources",
        "invalidCompetitionSources",
        "invalidKernelSources",
        "invalidModelSources",
    ]
    .into_iter()
    .find(|key| response[*key].as_array().is_some_and(|v| !v.is_empty()))
    .map(|key| format!("{key}: {}", response[key]))
}

fn map_session_status(status: Option<&str>) -> VmState {
    match status {
        None | Some("QUEUED") => VmState::Starting,
        Some("RUNNING") => VmState::Running,
        Some("CANCEL_REQUESTED") => VmState::Stopping,
        Some("COMPLETE" | "ERROR" | "CANCEL_ACKNOWLEDGED" | "NEW_SCRIPT") => VmState::Stopped,
        Some(_) => VmState::Unknown,
    }
}

#[async_trait]
impl CloudProvider for KaggleProvider {
    fn name(&self) -> &'static str {
        "kaggle"
    }

    async fn get_status(&self) -> Result<VmState, CloudError> {
        let body = json!({"userName": self.user, "kernelSlug": self.slug});
        let response = self.call("GetKernelSessionStatus", &body).await?;
        let status = response.json::<StatusResponse>().await?.status;
        Ok(map_session_status(status.as_deref()))
    }

    async fn get_public_ip(&self) -> Result<Option<IpAddr>, CloudError> {
        Ok(None)
    }

    async fn start_vm(&self) -> Result<(), CloudError> {
        info!(kernel = %self.slug, "Pushing Kaggle kernel to start a session");
        let request = self
            .save_request()
            .map_err(|body| CloudError::Api { status: 400, body })?;
        let response = self.call("SaveKernel", &request).await?.json().await?;
        match save_failure(&response) {
            Some(body) => Err(CloudError::Api { status: 422, body }),
            None => Ok(()),
        }
    }

    async fn stop_vm(&self) -> Result<(), CloudError> {
        if self.get_status().await? == VmState::Stopped {
            return Ok(());
        }
        info!(kernel = %self.slug, "Asking the Kaggle kernel to end its session");
        let response = self
            .client
            .post(&self.config.stop_url)
            .header("x-serverlessify-token", &self.config.stop_token)
            .send()
            .await?;
        ensure_success(response).await.map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{extract::State, http::HeaderMap, routing::post, Json, Router};
    use std::sync::{Arc, Mutex};

    type Calls = Arc<Mutex<Vec<(&'static str, Value)>>>;

    struct Fake {
        provider: KaggleProvider,
        calls: Calls,
        dir: PathBuf,
    }

    impl Drop for Fake {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.dir);
        }
    }

    async fn fake(name: &str, status: Value, saved: Value) -> Fake {
        let dir = std::env::temp_dir().join(format!("sl-kaggle-{}-{name}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(
            dir.join("kernel-metadata.json"),
            r#"{"id":"me/bot","title":"bot","code_file":"serve.py","language":"python",
                "kernel_type":"script","enable_gpu":true,"enable_internet":true,
                "machine_shape":"NvidiaTeslaT4","dataset_sources":["me/runtime"]}"#,
        )
        .unwrap();
        std::fs::write(dir.join("serve.py"), "print('hi')").unwrap();

        let calls: Calls = Arc::default();
        let app = Router::new()
            .route(
                "/kernels.KernelsApiService/GetKernelSessionStatus",
                post(move |headers: HeaderMap| async move {
                    assert_eq!(headers["authorization"], "Bearer api-token");
                    Json(status)
                }),
            )
            .route(
                "/kernels.KernelsApiService/SaveKernel",
                post(
                    |State(calls): State<Calls>, Json(body): Json<Value>| async move {
                        calls.lock().unwrap().push(("save", body));
                        Json(saved)
                    },
                ),
            )
            .route(
                "/stop",
                post(|State(calls): State<Calls>, headers: HeaderMap| async move {
                    let token = headers["x-serverlessify-token"].to_str().unwrap();
                    calls.lock().unwrap().push(("stop", json!(token)));
                }),
            )
            .with_state(Arc::clone(&calls));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let provider = KaggleProvider::new(KaggleConfig {
            stop_url: format!("{base}/stop"),
            api_base: base,
            api_token: "api-token".into(),
            kernel_dir: dir.clone(),
            stop_token: "stop-token".into(),
            session_timeout_secs: 7200,
        })
        .unwrap();
        Fake {
            provider,
            calls,
            dir,
        }
    }

    #[tokio::test]
    async fn status_reports_queued_when_the_api_omits_the_zero_value() {
        let queued = fake("queued", json!({}), json!({})).await;
        assert_eq!(
            queued.provider.get_status().await.unwrap(),
            VmState::Starting
        );
        let failed = fake("failed", json!({"status": "ERROR"}), json!({})).await;
        assert_eq!(
            failed.provider.get_status().await.unwrap(),
            VmState::Stopped
        );
        let odd = fake("odd", json!({"status": "SOMETHING_NEW"}), json!({})).await;
        assert_eq!(odd.provider.get_status().await.unwrap(), VmState::Unknown);
    }

    #[tokio::test]
    async fn start_pushes_the_code_with_a_session_cap() {
        let fake = fake("start", json!({}), json!({"versionNumber": 2})).await;
        fake.provider.start_vm().await.unwrap();
        let calls = fake.calls.lock().unwrap();
        let (_, body) = &calls[0];
        assert_eq!(body["slug"], "me/bot");
        assert_eq!(body["text"], "print('hi')");
        assert_eq!(body["isPrivate"], true);
        assert_eq!(body["machineShape"], "NvidiaTeslaT4");
        assert_eq!(body["datasetDataSources"], json!(["me/runtime"]));
        assert_eq!(body["sessionTimeoutSeconds"], 7200);
    }

    #[tokio::test]
    async fn start_fails_when_kaggle_reports_a_problem_in_a_200() {
        let quota = fake("quota", json!({}), json!({"error": "GPU quota reached"})).await;
        let error = quota.provider.start_vm().await.unwrap_err().to_string();
        assert!(error.contains("GPU quota reached"), "{error}");
        let source = json!({"error": "", "invalidDatasetSources": ["me/runtime"]});
        let missing = fake("missing", json!({}), source).await;
        assert!(missing.provider.start_vm().await.is_err());
    }

    #[tokio::test]
    async fn stop_calls_the_kernel_only_while_a_session_exists() {
        let live = fake("live", json!({"status": "RUNNING"}), json!({})).await;
        live.provider.stop_vm().await.unwrap();
        assert_eq!(
            *live.calls.lock().unwrap(),
            vec![("stop", json!("stop-token"))]
        );
        let ended = fake("ended", json!({"status": "COMPLETE"}), json!({})).await;
        ended.provider.stop_vm().await.unwrap();
        assert!(ended.calls.lock().unwrap().is_empty());
    }
}
