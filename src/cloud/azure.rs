use async_trait::async_trait;
use serde::Deserialize;
use serde_json::Value;
use std::net::IpAddr;
use std::time::{Duration, Instant};
use tokio::sync::RwLock;
use tracing::info;

use super::{CloudError, CloudProvider, VmState};

const AZURE_API_VERSION: &str = "2024-03-01";
const AZURE_NETWORK_API_VERSION: &str = "2026-03-01";

#[derive(Clone, Debug)]
pub struct AzureConfig {
    pub tenant_id: String,
    pub client_id: String,
    pub client_secret: String,
    pub subscription_id: String,
    pub resource_group: String,
    pub vm_name: String,
}

struct CachedToken {
    access_token: String,
    expires_at: Instant,
}

pub struct AzureProvider {
    config: AzureConfig,
    client: reqwest::Client,
    token_cache: RwLock<Option<CachedToken>>,
}

#[derive(Deserialize)]
struct TokenResponse {
    access_token: String,
    expires_in: u64,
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
            token_cache: RwLock::new(None),
        }
    }

    fn vm_base_url(&self) -> String {
        format!(
            "https://management.azure.com/subscriptions/{}/resourceGroups/{}/providers/Microsoft.Compute/virtualMachines/{}",
            self.config.subscription_id, self.config.resource_group, self.config.vm_name
        )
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

        let url = format!(
            "https://login.microsoftonline.com/{}/oauth2/v2.0/token",
            self.config.tenant_id
        );

        let resp = self
            .client
            .post(&url)
            .form(&[
                ("grant_type", "client_credentials"),
                ("client_id", self.config.client_id.as_str()),
                ("client_secret", self.config.client_secret.as_str()),
                ("scope", "https://management.azure.com/.default"),
            ])
            .send()
            .await?;

        if !resp.status().is_success() {
            let body = resp.text().await.unwrap_or_default();
            return Err(CloudError::Auth(body));
        }

        let token_resp: TokenResponse = resp.json().await?;
        let ttl = token_resp.expires_in.saturating_sub(120);

        let mut guard = self.token_cache.write().await;
        *guard = Some(CachedToken {
            access_token: token_resp.access_token.clone(),
            expires_at: Instant::now() + Duration::from_secs(ttl),
        });

        Ok(token_resp.access_token)
    }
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

        if !resp.status().is_success() {
            let status = resp.status().as_u16();
            let body = resp.text().await.unwrap_or_default();
            return Err(CloudError::Api { status, body });
        }

        let view: InstanceViewResponse = resp.json().await?;
        let power_code = view
            .statuses
            .unwrap_or_default()
            .into_iter()
            .filter_map(|s| s.code)
            .find(|c| c.starts_with("PowerState/"));

        let state = map_power_state(power_code.as_deref());

        Ok(state)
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
    use super::map_power_state;
    use crate::cloud::VmState;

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
