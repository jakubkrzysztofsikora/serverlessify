pub mod azure;
pub mod kaggle;
pub mod scaleway;

use async_trait::async_trait;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;
use std::time::Duration;
use thiserror::Error;
use tracing::{debug, info};

#[derive(Error, Debug)]
pub enum CloudError {
    #[error("HTTP request failed: {0}")]
    Http(#[from] reqwest::Error),

    #[error("Cloud API returned error ({status}): {body}")]
    Api { status: u16, body: String },

    #[error("Authentication failed: {0}")]
    Auth(String),

    #[error("this activation was already submitted; prepare a new one")]
    ActivationUsed,

    #[error("the VM is still being created and cannot be released yet")]
    StillCreating,

    #[error("{0}")]
    Window(&'static str),
}

impl CloudError {
    /// The provider answered and did not take the request. Timeouts and conflicts prove nothing.
    pub fn is_rejection(&self) -> bool {
        matches!(self, Self::Api { status, .. }
            if (400..500).contains(status) && !matches!(status, 408 | 409))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum VmState {
    Running,
    Starting,
    Stopping,
    Stopped,
    StoppedAllocated,
    Unknown,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DetectedVmMetadata {
    pub provider: String,
    pub vm_id: String,
    pub region_or_zone: String,
    pub resource_group: Option<String>,
    pub subscription_id: Option<String>,
    pub public_ip: Option<String>,
}

#[async_trait]
pub trait CloudProvider: Send + Sync {
    fn name(&self) -> &'static str;
    async fn get_status(&self) -> Result<VmState, CloudError>;
    async fn get_public_ip(&self) -> Result<Option<IpAddr>, CloudError>;
    async fn start_vm(&self) -> Result<(), CloudError>;
    /// False when `start_vm` creates a VM once and cannot power it on again
    fn can_restart(&self) -> bool {
        true
    }
    /// Stops/deallocates the VM to halt compute billing
    async fn stop_vm(&self) -> Result<(), CloudError>;
}

/// Automatically detects whether this process is running on an Azure VM or Scaleway VM
/// by probing their respective Instance Metadata Services (IMDS).
pub async fn detect_cloud_environment() -> Option<DetectedVmMetadata> {
    let client = reqwest::Client::builder()
        .timeout(Duration::from_secs(2))
        .build()
        .ok()?;

    let (azure_res, scw_res) =
        tokio::join!(probe_azure_imds(&client), probe_scaleway_imds(&client));

    if let Some(meta) = azure_res {
        info!(provider = "azure", vm = %meta.vm_id, "Detected Azure VM via IMDS");
        return Some(meta);
    }

    if let Some(meta) = scw_res {
        info!(provider = "scaleway", vm = %meta.vm_id, "Detected Scaleway VM via IMDS");
        return Some(meta);
    }

    debug!("No supported cloud VM metadata service detected");
    None
}

async fn probe_azure_imds(client: &reqwest::Client) -> Option<DetectedVmMetadata> {
    let resp = client
        .get("http://169.254.169.254/metadata/instance?api-version=2021-02-01")
        .header("Metadata", "true")
        .send()
        .await
        .ok()?;

    if !resp.status().is_success() {
        return None;
    }

    let json: serde_json::Value = resp.json().await.ok()?;
    let compute = json.get("compute")?;

    let public_ip = json
        .pointer("/network/interface/0/ipv4/ipAddress/0/publicIpAddress")
        .and_then(|v| v.as_str())
        .filter(|s| !s.is_empty())
        .map(String::from);

    Some(DetectedVmMetadata {
        provider: "azure".to_string(),
        vm_id: compute.get("name")?.as_str()?.to_string(),
        region_or_zone: compute.get("location")?.as_str()?.to_string(),
        resource_group: compute
            .get("resourceGroupName")
            .and_then(|v| v.as_str())
            .map(String::from),
        subscription_id: compute
            .get("subscriptionId")
            .and_then(|v| v.as_str())
            .map(String::from),
        public_ip,
    })
}

async fn probe_scaleway_imds(client: &reqwest::Client) -> Option<DetectedVmMetadata> {
    let resp = client
        .get("http://169.254.42.42/conf?format=json")
        .send()
        .await
        .ok()?;

    if !resp.status().is_success() {
        return None;
    }

    let json: serde_json::Value = resp.json().await.ok()?;
    let id = json.get("id")?.as_str()?.to_string();
    let zone = json
        .pointer("/location/zone_id")
        .and_then(|v| v.as_str())
        .unwrap_or("unknown")
        .to_string();
    let public_ip = json
        .pointer("/public_ip/address")
        .and_then(|v| v.as_str())
        .map(String::from);

    Some(DetectedVmMetadata {
        provider: "scaleway".to_string(),
        vm_id: id,
        region_or_zone: zone,
        resource_group: None,
        subscription_id: None,
        public_ip,
    })
}
