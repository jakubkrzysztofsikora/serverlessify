use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::info;

use super::{CloudError, CloudProvider, VmState};
use crate::window::{Start, Window, WINDOW_CLOSED_MESSAGE};

const AZURE_API_VERSION: &str = "2024-03-01";
const AZURE_NETWORK_API_VERSION: &str = "2026-03-01";
const AZURE_DEPLOYMENT_API_VERSION: &str = "2024-03-01";

pub enum AzureCredential {
    ClientSecret {
        tenant_id: String,
        client_id: String,
        client_secret: String,
    },
    ManagedIdentity {
        client_id: String,
    },
}

/// One resource-manager deployment that creates the VM. Its name can be used once.
pub struct AzureDeployment {
    pub name: String,
    pub request: Value,
    /// Permits the start and remembers it across restarts
    pub window: Arc<Window>,
}

pub struct AzureConfig {
    pub credential: AzureCredential,
    pub subscription_id: String,
    pub resource_group: String,
    pub vm_name: String,
    /// When set, waking creates the VM through this deployment and never starts it directly.
    pub deployment: Option<AzureDeployment>,
}

struct CachedToken {
    access_token: String,
    expires_at: Instant,
}

pub struct AzureProvider {
    config: AzureConfig,
    client: reqwest::Client,
    identity_client: reqwest::Client,
    token_cache: RwLock<Option<CachedToken>>,
    arm_url: String,
    identity_url: String,
}

/// The metadata service sends `expires_in` as text, the sign-in service as a number.
fn parse_token(body: &Value) -> Option<(String, u64)> {
    let expires_in = &body["expires_in"];
    Some((
        body["access_token"]
            .as_str()
            .filter(|t| !t.is_empty())?
            .to_owned(),
        expires_in
            .as_u64()
            .or_else(|| expires_in.as_str()?.parse().ok())?,
    ))
}

#[derive(Deserialize)]
struct InstanceViewResponse {
    statuses: Option<Vec<InstanceStatus>>,
}

#[derive(Deserialize)]
struct InstanceStatus {
    code: Option<String>,
}

impl AzureProvider {
    pub fn new(config: AzureConfig) -> Self {
        Self {
            config,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("failed to build reqwest client"),
            identity_client: reqwest::Client::builder()
                .no_proxy()
                .redirect(reqwest::redirect::Policy::none())
                .timeout(Duration::from_secs(10))
                .build()
                .expect("failed to build identity client"),
            token_cache: RwLock::new(None),
            arm_url: "https://management.azure.com".to_owned(),
            identity_url: "http://169.254.169.254".to_owned(),
        }
    }

    fn never_started(&self) -> bool {
        let deployment = self.config.deployment.as_ref();
        deployment.is_some_and(|deployment| deployment.window.never_started())
    }

    fn group_url(&self) -> String {
        format!(
            "{}/subscriptions/{}/resourceGroups/{}/providers",
            self.arm_url, self.config.subscription_id, self.config.resource_group
        )
    }

    fn vm_base_url(&self) -> String {
        format!(
            "{}/Microsoft.Compute/virtualMachines/{}",
            self.group_url(),
            self.config.vm_name
        )
    }

    fn deployment_url(&self, deployment: &AzureDeployment) -> String {
        format!(
            "{}/Microsoft.Resources/deployments/{}?api-version={}",
            self.group_url(),
            deployment.name,
            AZURE_DEPLOYMENT_API_VERSION
        )
    }

    async fn deployment_state(
        &self,
        deployment: &AzureDeployment,
        token: &str,
    ) -> Result<Option<String>, CloudError> {
        let response = self
            .client
            .get(self.deployment_url(deployment))
            .bearer_auth(token)
            .send()
            .await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let body: Value = accepted(response).await?.json().await?;
        Ok(Some(
            body.pointer("/properties/provisioningState")
                .and_then(Value::as_str)
                .unwrap_or_default()
                .to_owned(),
        ))
    }

    /// Azure ignores a deallocation while the VM is being created and keeps billing it,
    /// so a VM in creation counts as starting even when its power state says running.
    /// The deployment is read first: only a VM read after its end can prove the VM stays off.
    async fn one_time_status(
        &self,
        deployment: &AzureDeployment,
        token: &str,
    ) -> Result<VmState, CloudError> {
        let start = self.deployment_state(deployment, token).await?;
        if self.never_started() {
            return Ok(VmState::Stopped);
        }
        let power = self.created_vm_state(token).await?;
        let ended = matches!(start.as_deref(), Some("Succeeded" | "Failed" | "Canceled"));
        let state = match power {
            Some(power) if power != VmState::Stopped => power,
            _ if ended => VmState::Stopped,
            _ if start.is_some() => VmState::Starting,
            None if deployment
                .window
                .record()
                .is_ok_and(|record| record.start == Start::Unsent) =>
            {
                return Ok(VmState::Stopped)
            }
            _ => VmState::Unknown,
        };
        if start.is_some() || power.is_some() {
            deployment.window.observed(state == VmState::Stopped).await;
        }
        Ok(state)
    }

    async fn created_vm_state(&self, token: &str) -> Result<Option<VmState>, CloudError> {
        let url = format!(
            "{}?$expand=instanceView&api-version={}",
            self.vm_base_url(),
            AZURE_API_VERSION
        );
        let response = self.client.get(&url).bearer_auth(token).send().await?;
        if response.status() == reqwest::StatusCode::NOT_FOUND {
            return Ok(None);
        }
        let vm: Value = accepted(response).await?.json().await?;
        let provisioning = vm.pointer("/properties/provisioningState");
        if provisioning
            .and_then(Value::as_str)
            .is_some_and(|state| state.eq_ignore_ascii_case("Creating"))
        {
            return Ok(Some(VmState::Starting));
        }
        let statuses = vm.pointer("/properties/instanceView/statuses");
        Ok(Some(map_power_state(
            statuses
                .and_then(Value::as_array)
                .into_iter()
                .flatten()
                .filter_map(|status| status["code"].as_str())
                .find(|code| code.starts_with("PowerState/")),
        )))
    }

    async fn submit(&self, deployment: &AzureDeployment, token: &str) -> Result<(), CloudError> {
        if self.deployment_state(deployment, token).await?.is_some() {
            return Err(CloudError::ActivationUsed);
        }
        let send = || async {
            info!(vm = %self.config.vm_name, deployment = %deployment.name, "Submitting Azure VM deployment");
            let response = self
                .client
                .put(self.deployment_url(deployment))
                .bearer_auth(token)
                .json(&deployment.request)
                .send()
                .await?;
            let body = accepted(response).await?.json::<Value>().await;
            Ok(body.ok().and_then(|body| {
                let reference = body.pointer("/properties/correlationId")?;
                Some(reference.as_str()?.to_owned())
            }))
        };
        deployment.window.dispatch(send).await
    }

    fn network_resource_url(&self, resource_id: &str, resource_type: &str) -> Option<reqwest::Url> {
        let lower_id = resource_id.to_ascii_lowercase();
        let subscription_prefix = format!(
            "/subscriptions/{}/",
            self.config.subscription_id.to_ascii_lowercase()
        );
        if !lower_id.starts_with(&subscription_prefix)
            || !lower_id.contains(resource_type)
            || resource_id.contains(['?', '#'])
        {
            return None;
        }

        let mut url =
            reqwest::Url::parse(&format!("https://management.azure.com{resource_id}")).ok()?;
        if url.host_str() != Some("management.azure.com") {
            return None;
        }
        url.query_pairs_mut()
            .append_pair("api-version", AZURE_NETWORK_API_VERSION);
        Some(url)
    }

    async fn get_resource_json(
        &self,
        url: &reqwest::Url,
        token: &str,
    ) -> Result<Value, CloudError> {
        let response = self
            .client
            .get(url.clone())
            .bearer_auth(token)
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = response.text().await.unwrap_or_default();
            return Err(CloudError::Api { status, body });
        }
        Ok(response.json().await?)
    }

    async fn get_access_token(&self) -> Result<String, CloudError> {
        {
            let guard = self.token_cache.read().await;
            if let Some(cached) = guard.as_ref() {
                if Instant::now() < cached.expires_at {
                    return Ok(cached.access_token.clone());
                }
            }
        }

        let request = match &self.config.credential {
            AzureCredential::ManagedIdentity { client_id } => self
                .identity_client
                .get(format!(
                    "{}/metadata/identity/oauth2/token",
                    self.identity_url
                ))
                .header("Metadata", "true")
                .query(&[
                    ("api-version", "2018-02-01"),
                    ("resource", "https://management.azure.com/"),
                    ("client_id", client_id.as_str()),
                ]),
            AzureCredential::ClientSecret {
                tenant_id,
                client_id,
                client_secret,
            } => self
                .client
                .post(format!(
                    "https://login.microsoftonline.com/{tenant_id}/oauth2/v2.0/token"
                ))
                .form(&[
                    ("grant_type", "client_credentials"),
                    ("client_id", client_id.as_str()),
                    ("client_secret", client_secret.as_str()),
                    ("scope", "https://management.azure.com/.default"),
                ]),
        };
        let resp = request.send().await?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CloudError::Auth(body));
        }

        let (access_token, expires_in) = parse_token(&resp.json().await?)
            .ok_or_else(|| CloudError::Auth("the token response is incomplete".to_owned()))?;

        let mut guard = self.token_cache.write().await;
        *guard = Some(CachedToken {
            access_token: access_token.clone(),
            expires_at: Instant::now() + Duration::from_secs(expires_in.saturating_sub(120)),
        });

        Ok(access_token)
    }
}

async fn accepted(response: reqwest::Response) -> Result<reqwest::Response, CloudError> {
    if response.status().is_success() {
        return Ok(response);
    }
    let status = response.status().as_u16();
    let body = response.text().await.unwrap_or_default();
    Err(CloudError::Api { status, body })
}

fn map_power_state(power_code: Option<&str>) -> VmState {
    match power_code {
        Some("PowerState/running") => VmState::Running,
        Some("PowerState/starting") => VmState::Starting,
        Some("PowerState/stopping") | Some("PowerState/deallocating") => VmState::Stopping,
        Some("PowerState/deallocated") => VmState::Stopped,
        Some("PowerState/stopped") => VmState::StoppedAllocated,
        _ => VmState::Unknown,
    }
}

#[async_trait]
impl CloudProvider for AzureProvider {
    fn name(&self) -> &'static str {
        "azure"
    }

    fn can_restart(&self) -> bool {
        self.config.deployment.is_none()
    }

    async fn get_status(&self) -> Result<VmState, CloudError> {
        if self.never_started() {
            return Ok(VmState::Stopped);
        }
        let token = self.get_access_token().await?;
        if let Some(deployment) = &self.config.deployment {
            return self.one_time_status(deployment, &token).await;
        }
        let url = format!(
            "{}/instanceView?api-version={}",
            self.vm_base_url(),
            AZURE_API_VERSION
        );

        let resp = self.client.get(&url).bearer_auth(&token).send().await?;
        let view: InstanceViewResponse = accepted(resp).await?.json().await?;
        let power_code = view
            .statuses
            .unwrap_or_default()
            .into_iter()
            .filter_map(|s| s.code)
            .find(|c| c.starts_with("PowerState/"));

        Ok(map_power_state(power_code.as_deref()))
    }

    async fn get_public_ip(&self) -> Result<Option<IpAddr>, CloudError> {
        let token = self.get_access_token().await?;
        let vm_url = format!("{}?api-version={}", self.vm_base_url(), AZURE_API_VERSION);
        let vm_response = self.client.get(&vm_url).bearer_auth(&token).send().await?;
        if !vm_response.status().is_success() {
            let status = vm_response.status().as_u16();
            let body = vm_response.text().await.unwrap_or_default();
            return Err(CloudError::Api { status, body });
        }
        let vm: Value = vm_response.json().await?;
        let Some(network_interfaces) = vm
            .pointer("/properties/networkProfile/networkInterfaces")
            .and_then(Value::as_array)
        else {
            return Ok(None);
        };
        let Some(network_interface_id) = network_interfaces
            .iter()
            .find(|network_interface| {
                network_interface.get("primary").and_then(Value::as_bool) == Some(true)
            })
            .or_else(|| network_interfaces.first())
            .and_then(|network_interface| network_interface.get("id"))
            .and_then(Value::as_str)
        else {
            return Ok(None);
        };
        let Some(network_interface_url) = self.network_resource_url(
            network_interface_id,
            "/providers/microsoft.network/networkinterfaces/",
        ) else {
            return Ok(None);
        };
        let network_interface = self
            .get_resource_json(&network_interface_url, &token)
            .await?;
        let Some(ip_configurations) = network_interface
            .pointer("/properties/ipConfigurations")
            .and_then(Value::as_array)
        else {
            return Ok(None);
        };
        let Some(public_ip_id) = ip_configurations
            .iter()
            .find(|ip_configuration| {
                ip_configuration
                    .pointer("/properties/primary")
                    .and_then(Value::as_bool)
                    == Some(true)
            })
            .or_else(|| ip_configurations.first())
            .and_then(|ip_configuration| ip_configuration.pointer("/properties/publicIPAddress/id"))
            .and_then(Value::as_str)
        else {
            return Ok(None);
        };
        let Some(public_ip_url) = self.network_resource_url(
            public_ip_id,
            "/providers/microsoft.network/publicipaddresses/",
        ) else {
            return Ok(None);
        };
        let public_ip = self.get_resource_json(&public_ip_url, &token).await?;
        Ok(public_ip
            .pointer("/properties/ipAddress")
            .and_then(Value::as_str)
            .and_then(|address| address.parse().ok()))
    }

    async fn start_vm(&self) -> Result<(), CloudError> {
        if self.never_started() {
            return Err(CloudError::Window(WINDOW_CLOSED_MESSAGE));
        }
        let token = self.get_access_token().await?;
        if let Some(deployment) = &self.config.deployment {
            return self.submit(deployment, &token).await;
        }
        let url = format!(
            "{}/start?api-version={}",
            self.vm_base_url(),
            AZURE_API_VERSION
        );

        info!(vm = %self.config.vm_name, "Issuing Azure VM start");
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&token)
            .header("Content-Length", "0")
            .send()
            .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(CloudError::Api { status, body });
        }

        Ok(())
    }

    async fn stop_vm(&self) -> Result<(), CloudError> {
        if self.config.deployment.is_some() && self.get_status().await? == VmState::Starting {
            return Err(CloudError::StillCreating);
        }
        let token = self.get_access_token().await?;
        // Using `deallocate` (not `powerOff`) releases compute resources and stops Azure VM billing.
        let url = format!(
            "{}/deallocate?api-version={}",
            self.vm_base_url(),
            AZURE_API_VERSION
        );

        info!(vm = %self.config.vm_name, "Issuing Azure VM deallocate to stop billing");
        let resp = self
            .client
            .post(&url)
            .bearer_auth(&token)
            .header("Content-Length", "0")
            .send()
            .await?;

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(CloudError::Api { status, body });
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::{
        map_power_state, AzureConfig, AzureCredential, AzureDeployment, AzureProvider, Value,
    };
    use crate::cloud::{CloudError, CloudProvider, VmState};
    use crate::window::{self, tests::temp_file, Record, Start, Window};
    use axum::{
        body::Body,
        extract::{Request, State},
        http::StatusCode,
        response::{IntoResponse, Response},
        Json, Router,
    };
    use serde_json::json;
    use std::path::{Path, PathBuf};
    use std::sync::{Arc, Mutex};

    const VM: &str =
        "/subscriptions/sub/resourceGroups/group/providers/Microsoft.Compute/virtualMachines/vm-a";
    const DEPLOYMENT: &str =
        "/subscriptions/sub/resourceGroups/group/providers/Microsoft.Resources/deployments/dep-a";

    #[derive(Default)]
    struct Cloud {
        calls: Vec<String>,
        body: Value,
        identity_down: bool,
        put_reply: Option<u16>,
        accepts_before_reply: bool,
        deployment: Option<&'static str>,
        vm: Option<[&'static str; 2]>,
    }

    type Shared = Arc<Mutex<Cloud>>;

    async fn answer(State(cloud): State<Shared>, request: Request<Body>) -> Response {
        let (parts, body) = request.into_parts();
        let body = axum::body::to_bytes(body, 1 << 20).await.unwrap();
        let mut cloud = cloud.lock().unwrap();
        let path = parts.uri.path().to_owned();
        cloud.calls.push(format!("{} {path}", parts.method));
        if path == "/metadata/identity/oauth2/token" {
            assert_eq!(parts.headers["metadata"], "true");
            assert!(parts.uri.query().unwrap().contains("client_id=identity-a"));
            return if cloud.identity_down {
                (StatusCode::BAD_REQUEST, "identity not found").into_response()
            } else {
                Json(json!({"access_token": "arm-token", "expires_in": "3599"})).into_response()
            };
        }
        assert_eq!(parts.headers["authorization"], "Bearer arm-token");
        match (parts.method.as_str(), path.as_str()) {
            ("PUT", DEPLOYMENT) => {
                cloud.body = serde_json::from_slice(&body).unwrap();
                if cloud.accepts_before_reply || cloud.put_reply.is_none() {
                    cloud.deployment = Some("Accepted");
                }
                let status = StatusCode::from_u16(cloud.put_reply.unwrap_or(201)).unwrap();
                (status, r#"{"properties": {"correlationId": "ref-1"}}"#).into_response()
            }
            ("GET", DEPLOYMENT) => match cloud.deployment {
                Some(state) => {
                    Json(json!({"properties": {"provisioningState": state}})).into_response()
                }
                None => StatusCode::NOT_FOUND.into_response(),
            },
            ("GET", VM) => match cloud.vm {
                Some([provisioning, power]) => {
                    assert!(parts.uri.query().unwrap().contains("$expand=instanceView"));
                    let statuses = json!([{"code": "ProvisioningState/other"}, {"code": power}]);
                    Json(json!({"properties": {
                        "provisioningState": provisioning,
                        "instanceView": {"statuses": statuses},
                    }}))
                    .into_response()
                }
                None => StatusCode::NOT_FOUND.into_response(),
            },
            ("GET", path) if path == format!("{VM}/instanceView") => Json(json!({"statuses": [
                {"code": "ProvisioningState/creating"}, {"code": "PowerState/running"},
            ]}))
            .into_response(),
            _ => StatusCode::ACCEPTED.into_response(),
        }
    }

    fn new_window() -> PathBuf {
        let path = temp_file();
        window::open(&path, "w1", VM, "dep-a", window::now_epoch() + 600).unwrap();
        path
    }

    fn record(provider: &AzureProvider) -> Record {
        window::load(&provider.config.deployment.as_ref().unwrap().window.path).unwrap()
    }

    /// What a restarted proxy has: the same cloud and the same file, and nothing in memory.
    fn restarted(provider: &AzureProvider) -> AzureProvider {
        let path = &provider.config.deployment.as_ref().unwrap().window.path;
        connect(path, &provider.arm_url)
    }

    async fn provider(cloud: Cloud) -> (AzureProvider, Shared) {
        let cloud = Arc::new(Mutex::new(cloud));
        let app = Router::new()
            .fallback(answer)
            .with_state(Arc::clone(&cloud));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = format!("http://{}", listener.local_addr().unwrap());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (connect(&new_window(), &address), cloud)
    }

    fn connect(path: &Path, address: &str) -> AzureProvider {
        let mut provider = AzureProvider::new(AzureConfig {
            credential: AzureCredential::ManagedIdentity {
                client_id: "identity-a".to_owned(),
            },
            subscription_id: "sub".to_owned(),
            resource_group: "group".to_owned(),
            vm_name: "vm-a".to_owned(),
            deployment: Some(AzureDeployment {
                name: "dep-a".to_owned(),
                request: json!({"properties": {"mode": "Incremental"}}),
                window: Arc::new(Window {
                    path: path.to_owned(),
                    window: "w1".to_owned(),
                    vm: VM.to_owned(),
                    operation_id: "dep-a".to_owned(),
                    start_secs: 60,
                }),
            }),
        });
        provider.arm_url = address.to_owned();
        provider.identity_url = address.to_owned();
        provider
    }

    fn count(cloud: &Shared, call: &str) -> usize {
        let cloud = cloud.lock().unwrap();
        cloud.calls.iter().filter(|c| c.starts_with(call)).count()
    }

    #[tokio::test]
    async fn without_a_deployment_the_vm_is_read_and_started_as_before() {
        let (mut provider, cloud) = provider(Cloud::default()).await;
        provider.config.deployment = None;
        assert!(provider.can_restart());
        assert_eq!(provider.get_status().await.unwrap(), VmState::Running);
        provider.start_vm().await.unwrap();
        provider.stop_vm().await.unwrap();
        assert_eq!(count(&cloud, &format!("POST {VM}/start")), 1);
        assert_eq!(count(&cloud, &format!("POST {VM}/deallocate")), 1);
        assert_eq!(count(&cloud, "PUT "), 0);
    }

    #[tokio::test]
    async fn a_finished_deployment_without_a_vm_is_off_and_used() {
        for state in ["Succeeded", "Failed", "Canceled"] {
            let (provider, cloud) = provider(Cloud {
                deployment: Some(state),
                ..Cloud::default()
            })
            .await;
            assert_eq!(provider.get_status().await.unwrap(), VmState::Stopped);
            assert!(matches!(
                provider.start_vm().await,
                Err(CloudError::ActivationUsed)
            ));
            assert_eq!(count(&cloud, "PUT "), 0);
        }
    }

    #[tokio::test]
    async fn a_rejected_submission_can_be_repeated_but_an_unclear_one_cannot() {
        for (status, repeatable) in [
            (400, true),
            (403, true),
            (429, true),
            (408, false),
            (409, false),
            (500, false),
            (504, false),
        ] {
            let (provider, cloud) = provider(Cloud {
                put_reply: Some(status),
                ..Cloud::default()
            })
            .await;
            assert!(matches!(
                provider.start_vm().await,
                Err(CloudError::Api { status: got, .. }) if got == status
            ));
            let expected = if repeatable {
                VmState::Stopped
            } else {
                VmState::Unknown
            };
            assert_eq!(provider.get_status().await.unwrap(), expected, "{status}");
            cloud.lock().unwrap().put_reply = None;
            assert_eq!(provider.start_vm().await.is_ok(), repeatable, "{status}");
            assert_eq!(count(&cloud, "PUT "), 1 + usize::from(repeatable));
        }
    }

    #[tokio::test]
    async fn a_start_accepted_without_a_reply_is_followed_to_its_receipt_after_a_restart() {
        let (first, cloud) = provider(Cloud {
            put_reply: Some(504),
            accepts_before_reply: true,
            ..Cloud::default()
        })
        .await;
        assert!(first.start_vm().await.is_err());
        assert_eq!(record(&first).start, Start::Pending);

        let second = restarted(&first);
        assert_eq!(second.get_status().await.unwrap(), VmState::Starting);
        assert_eq!(record(&second).start, Start::Accepted);
        let steps = [
            (
                "Running",
                Some(["Creating", "PowerState/running"]),
                VmState::Starting,
            ),
            (
                "Succeeded",
                Some(["Succeeded", "PowerState/running"]),
                VmState::Running,
            ),
            (
                "Succeeded",
                Some(["Succeeded", "PowerState/stopped"]),
                VmState::StoppedAllocated,
            ),
            (
                "Running",
                Some(["Succeeded", "PowerState/deallocated"]),
                VmState::Starting,
            ),
            ("Running", None, VmState::Starting),
        ];
        for (deployment, vm, expected) in steps {
            {
                let mut cloud = cloud.lock().unwrap();
                (cloud.deployment, cloud.vm) = (Some(deployment), vm);
            }
            assert_eq!(second.get_status().await.unwrap(), expected);
            assert_eq!(record(&second).stopped_at, None, "{deployment} {vm:?}");
        }
        {
            let mut cloud = cloud.lock().unwrap();
            cloud.deployment = Some("Succeeded");
            cloud.vm = Some(["Succeeded", "PowerState/deallocated"]);
        }
        assert_eq!(second.get_status().await.unwrap(), VmState::Stopped);
        assert!(record(&second).stopped_at.is_some());
        assert!(second.start_vm().await.is_err());
        assert_eq!(count(&cloud, "PUT "), 1);
    }

    #[tokio::test]
    async fn a_start_the_cloud_does_not_know_stays_blocked_after_a_restart() {
        let (first, cloud) = provider(Cloud {
            put_reply: Some(504),
            ..Cloud::default()
        })
        .await;
        assert!(first.start_vm().await.is_err());
        cloud.lock().unwrap().put_reply = None;
        let second = restarted(&first);
        for _ in 0..2 {
            assert_eq!(second.get_status().await.unwrap(), VmState::Unknown);
            assert!(second.start_vm().await.is_err());
        }
        let open = record(&second);
        assert!(open.start == Start::Pending && open.stopped_at.is_none());
        let path = &second.config.deployment.as_ref().unwrap().window.path;
        let cutoff = window::now_epoch() + 600;
        assert!(window::open(path, "w2", "/vm-b", "dep-b", cutoff).is_err());
        assert_eq!(count(&cloud, "PUT "), 1);
    }

    #[tokio::test]
    async fn a_revoked_window_starts_nothing_and_can_still_release_its_vm() {
        let (provider, cloud) = provider(Cloud::default()).await;
        let path = &provider.config.deployment.as_ref().unwrap().window.path;
        window::revoke(path, "w1").unwrap();
        assert!(matches!(
            provider.start_vm().await,
            Err(CloudError::Window(window::WINDOW_CLOSED_MESSAGE))
        ));
        assert_eq!(provider.get_status().await.unwrap(), VmState::Stopped);
        assert_eq!(count(&cloud, ""), 0);
        std::fs::remove_file(path).unwrap();
        cloud.lock().unwrap().vm = Some(["Succeeded", "PowerState/running"]);
        assert_eq!(provider.get_status().await.unwrap(), VmState::Running);
        provider.stop_vm().await.unwrap();
        assert_eq!(count(&cloud, &format!("POST {VM}/deallocate")), 1);
    }

    #[tokio::test]
    async fn waking_submits_the_named_deployment_once_and_never_starts_the_vm() {
        let (provider, cloud) = provider(Cloud::default()).await;
        assert!(!provider.can_restart());
        assert_eq!(provider.get_status().await.unwrap(), VmState::Stopped);
        provider.start_vm().await.unwrap();
        assert_eq!(provider.get_status().await.unwrap(), VmState::Starting);
        assert!(matches!(
            provider.start_vm().await,
            Err(CloudError::ActivationUsed)
        ));
        assert_eq!(count(&cloud, "PUT "), 1);
        assert_eq!(count(&cloud, "POST "), 0);
        assert_eq!(count(&cloud, "GET /metadata"), 1);
        assert_eq!(record(&provider).provider_ref.as_deref(), Some("ref-1"));
        assert_eq!(
            cloud.lock().unwrap().body,
            json!({"properties": {"mode": "Incremental"}})
        );
    }

    #[tokio::test]
    async fn an_activation_used_before_a_restart_is_not_submitted_again() {
        let (provider, cloud) = provider(Cloud {
            deployment: Some("Succeeded"),
            vm: Some(["Succeeded", "PowerState/deallocated"]),
            ..Cloud::default()
        })
        .await;
        assert_eq!(provider.get_status().await.unwrap(), VmState::Stopped);
        assert!(matches!(
            provider.start_vm().await,
            Err(CloudError::ActivationUsed)
        ));
        assert_eq!(count(&cloud, "PUT ") + count(&cloud, "POST "), 0);
    }

    #[tokio::test]
    async fn a_failed_managed_identity_makes_no_azure_call() {
        let (provider, cloud) = provider(Cloud {
            identity_down: true,
            ..Cloud::default()
        })
        .await;
        assert!(matches!(
            provider.start_vm().await,
            Err(CloudError::Auth(_))
        ));
        assert!(matches!(
            provider.get_status().await,
            Err(CloudError::Auth(_))
        ));
        assert!(matches!(provider.stop_vm().await, Err(CloudError::Auth(_))));
        let cloud = cloud.lock().unwrap();
        assert_eq!(cloud.calls.len(), 3);
        assert!(cloud
            .calls
            .iter()
            .all(|call| call == "GET /metadata/identity/oauth2/token"));
    }

    #[tokio::test]
    async fn a_vm_still_being_created_is_starting_and_is_not_deallocated() {
        let (provider, cloud) = provider(Cloud {
            deployment: Some("Running"),
            vm: Some(["Creating", "PowerState/running"]),
            ..Cloud::default()
        })
        .await;
        assert_eq!(provider.get_status().await.unwrap(), VmState::Starting);
        assert!(matches!(
            provider.stop_vm().await,
            Err(CloudError::StillCreating)
        ));
        assert_eq!(count(&cloud, "POST "), 0);
        cloud.lock().unwrap().vm = Some(["Succeeded", "PowerState/running"]);
        provider.stop_vm().await.unwrap();
        assert_eq!(count(&cloud, &format!("POST {VM}/deallocate")), 1);
    }

    #[test]
    fn allocated_stopped_state_is_not_deallocated() {
        assert_eq!(
            map_power_state(Some("PowerState/stopped")),
            VmState::StoppedAllocated
        );
        assert_eq!(
            map_power_state(Some("PowerState/deallocated")),
            VmState::Stopped
        );
    }
}
