use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::time::Duration;
use tracing::info;

use super::{CloudError, CloudProvider, VmState};

#[derive(Clone, Debug)]
pub struct ScalewayConfig {
    pub secret_key: String,
    pub zone: String,
    pub server_id: String,
}

pub struct ScalewayProvider {
    config: ScalewayConfig,
    client: reqwest::Client,
}

#[derive(Serialize)]
struct ActionRequest<'a> {
    action: &'a str,
}

#[derive(Deserialize)]
struct ServerResponse {
    server: ServerInfo,
}

#[derive(Deserialize)]
struct ServerInfo {
    state: String,
    #[serde(default)]
    public_ips: Vec<ServerIp>,
}

#[derive(Deserialize)]
struct ServerIp {
    address: String,
    family: Option<String>,
}

impl ScalewayProvider {
    pub fn new(config: ScalewayConfig) -> Self {
        Self {
            config,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .expect("failed to build reqwest client"),
        }
    }

    fn server_url(&self) -> String {
        format!(
            "https://api.scaleway.com/instance/v1/zones/{}/servers/{}",
            self.config.zone, self.config.server_id
        )
    }

    async fn get_server(&self) -> Result<ServerInfo, CloudError> {
        let response = self
            .client
            .get(&self.server_url())
            .header("X-Auth-Token", &self.config.secret_key)
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status().as_u16();
            let body = response.text().await.unwrap_or_default();
            return Err(CloudError::Api { status, body });
        }
        Ok(response.json::<ServerResponse>().await?.server)
    }

    async fn send_action(&self, action: &str) -> Result<(), CloudError> {
        let url = format!("{}/action", self.server_url());
        let resp = self
            .client
            .post(&url)
            .header("X-Auth-Token", &self.config.secret_key)
            .json(&ActionRequest { action })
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


fn map_server_state(state: &str) -> VmState {
    match state {
        "running" => VmState::Running,
        "starting" => VmState::Starting,
        "stopping" => VmState::Stopping,
        "stopped" => VmState::Stopped,
        "stopped in place" => VmState::StoppedAllocated,
        _ => VmState::Unknown,
    }
}
#[async_trait]

impl CloudProvider for ScalewayProvider {
    fn name(&self) -> &'static str {
        "scaleway"
    }

    async fn get_status(&self) -> Result<VmState, CloudError> {
        let server = self.get_server().await?;
        let state = map_server_state(&server.state);

        Ok(state)
    }

    async fn get_public_ip(&self) -> Result<Option<IpAddr>, CloudError> {
        let server = self.get_server().await?;
        Ok(server
            .public_ips
            .into_iter()
            .filter(|ip| ip.family.as_deref().map_or(true, |family| family == "inet"))
            .find_map(|ip| ip.address.parse::<IpAddr>().ok().filter(IpAddr::is_ipv4)))
    }

    async fn start_vm(&self) -> Result<(), CloudError> {
        info!(server = %self.config.server_id, zone = %self.config.zone, "Issuing Scaleway poweron");
        self.send_action("poweron").await
    }

    async fn stop_vm(&self) -> Result<(), CloudError> {
        // `poweroff` releases compute billing on Scaleway while keeping attached volumes intact.
        info!(server = %self.config.server_id, zone = %self.config.zone, "Issuing Scaleway poweroff to stop billing");
        self.send_action("poweroff").await
    }
}

#[cfg(test)]
mod tests {
    use super::map_server_state;
    use crate::cloud::VmState;

    #[test]
    fn stopped_in_place_state_is_not_deallocated() {
        assert_eq!(
            map_server_state("stopped in place"),
            VmState::StoppedAllocated
        );
        assert_eq!(map_server_state("stopped"), VmState::Stopped);
    }
}
