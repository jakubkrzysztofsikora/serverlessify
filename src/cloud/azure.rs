use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::info;

use super::{CloudError, CloudProvider, VmState};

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
    submitted: AtomicBool,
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
            submitted: AtomicBool::new(false),
            arm_url: "https://management.azure.com".to_owned(),
            identity_url: "http://169.254.169.254".to_owned(),
        }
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

    async fn submit(&self, deployment: &AzureDeployment, token: &str) -> Result<(), CloudError> {
        if self.submitted.load(Ordering::SeqCst)
            || self.deployment_state(deployment, token).await?.is_some()
            || self.submitted.swap(true, Ordering::SeqCst)
        {
            return Err(CloudError::ActivationUsed);
        }
        info!(vm = %self.config.vm_name, deployment = %deployment.name, "Submitting Azure VM deployment");
        let response = self
            .client
            .put(self.deployment_url(deployment))
            .bearer_auth(token)
            .json(&deployment.request)
            .send()
            .await?;
        accepted(response).await?;
        Ok(())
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

/// Azure ignores a deallocation while the VM is being created and keeps billing it,
/// so a VM in creation counts as starting even when its power state says running.
fn map_statuses(codes: &[String]) -> VmState {
    if codes
        .iter()
        .any(|code| code.eq_ignore_ascii_case("ProvisioningState/creating"))
    {
        return VmState::Starting;
    }
    map_power_state(
        codes
            .iter()
            .map(String::as_str)
            .find(|code| code.starts_with("PowerState/")),
    )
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

    async fn get_status(&self) -> Result<VmState, CloudError> {
        let token = self.get_access_token().await?;
        let url = format!(
            "{}/instanceView?api-version={}",
            self.vm_base_url(),
            AZURE_API_VERSION
        );

        let resp = self.client.get(&url).bearer_auth(&token).send().await?;

        if let (reqwest::StatusCode::NOT_FOUND, Some(deployment)) =
            (resp.status(), &self.config.deployment)
        {
            return Ok(
                match self.deployment_state(deployment, &token).await?.as_deref() {
                    None if !self.submitted.load(Ordering::SeqCst) => VmState::Stopped,
                    Some("Accepted" | "Running") => VmState::Starting,
                    _ => VmState::Unknown,
                },
            );
        }

        let view: InstanceViewResponse = accepted(resp).await?.json().await?;
        let codes: Vec<String> = view
            .statuses
            .unwrap_or_default()
            .into_iter()
            .filter_map(|s| s.code)
            .collect();
        Ok(map_statuses(&codes))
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
    use axum::{
        body::Body,
        extract::{Request, State},
        http::StatusCode,
        response::{IntoResponse, Response},
        Json, Router,
    };
    use serde_json::json;
    use std::sync::{Arc, Mutex};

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
