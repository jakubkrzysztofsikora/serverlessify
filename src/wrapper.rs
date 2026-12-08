use serde::Serialize;
use std::net::{IpAddr, SocketAddr};
use std::process::Stdio;
use std::time::Duration;
use tokio::process::Command;
use tracing::{error, info, warn};

use crate::cloud::{detect_cloud_environment, DetectedVmMetadata};

pub struct WrapperConfig {
    pub port: u16,
    pub proxy_register_url: Option<String>,
    pub admin_token: Option<String>,
    pub restart_delay_secs: u64,
    pub cmd: Vec<String>,
}

#[derive(Serialize)]
struct RegisterRequest {
    target_url: String,
}

fn registration_target(port: u16, metadata: Option<&DetectedVmMetadata>) -> Option<String> {
    let address = metadata?.public_ip.as_deref()?.parse::<IpAddr>().ok()?;
    Some(format!("http://{}", SocketAddr::new(address, port)))
}

async fn register_with_proxy(
    client: reqwest::Client,
    register_url: String,
    target_url: String,
    admin_token: Option<String>,
    retry_delay: Duration,
) {
    loop {
        let mut request = client.post(&register_url).json(&RegisterRequest {
            target_url: target_url.clone(),
        });
        if let Some(token) = admin_token.as_deref() {
            request = request.header("x-serverlessify-token", token);
        }

        match request.send().await {
            Ok(response) if response.status().is_success() => {
                info!(%register_url, %target_url, "Successfully registered VM with wake-proxy");
                return;
            }
            Ok(response) => {
                let status = response.status();
                warn!(%status, "Wake-proxy registration returned non-2xx status");
                if !status.is_server_error()
                    && status != reqwest::StatusCode::REQUEST_TIMEOUT
                    && status != reqwest::StatusCode::TOO_MANY_REQUESTS
                {
                    return;
                }
            }
            Err(error) => {
                warn!(error = %error, "Failed to reach wake-proxy for registration");
            }
        }

        tokio::time::sleep(retry_delay).await;
    }
}

pub async fn run_wrapper(cfg: WrapperConfig) -> Result<(), Box<dyn std::error::Error>> {
    let metadata = detect_cloud_environment().await;

    match &metadata {
        Some(meta) => {
            info!(
                provider = %meta.provider,
                vm_id = %meta.vm_id,
                region_or_zone = %meta.region_or_zone,
                public_ip = ?meta.public_ip,
                "Cloud VM auto-detected"
            );
        }
        None => {
            warn!("Could not detect Azure or Scaleway IMDS — supervising workload locally");
        }
    }

    if let Some(register_url) = cfg.proxy_register_url.clone() {
        if let Some(target_url) = registration_target(cfg.port, metadata.as_ref()) {
            let client = reqwest::Client::builder()
                .timeout(Duration::from_secs(5))
                .redirect(reqwest::redirect::Policy::none())
                .build()?;
            tokio::spawn(register_with_proxy(
                client,
                register_url,
                target_url,
                cfg.admin_token.clone(),
                Duration::from_secs(5),
            ));
        } else {
            warn!("Cannot register wrapped workload without a detected public IP");
        }
    }

    let program = &cfg.cmd[0];
    let args = &cfg.cmd[1..];

    info!(program = %program, ?args, "Starting wrapped workload");

    loop {
        let mut child = Command::new(program)
            .args(args)
            .stdin(Stdio::inherit())
            .stdout(Stdio::inherit())
            .stderr(Stdio::inherit())
            .spawn()?;

        tokio::select! {
            status = child.wait() => {
                match status {
                    Ok(exit) if exit.success() => {
                        info!("Wrapped workload exited cleanly (code 0); shutting down wrapper");
                        break;
                    }
                    Ok(exit) => {
                        error!(?exit, delay = cfg.restart_delay_secs, "Wrapped workload crashed — restarting");
                    }
                    Err(err) => {
                        error!(error = %err, delay = cfg.restart_delay_secs, "Error waiting for workload — restarting");
                    }
                }
                tokio::time::sleep(Duration::from_secs(cfg.restart_delay_secs)).await;
            }
            _ = tokio::signal::ctrl_c() => {
                info!("Received SIGINT/Ctrl-C — terminating wrapped workload");
                let _ = child.kill().await;
                break;
            }
        }
    }

    Ok(())
}
#[cfg(test)]
mod tests {
    use super::{register_with_proxy, registration_target};
    use crate::cloud::DetectedVmMetadata;
    use axum::{http::StatusCode, routing::post, Router};
    use std::sync::{
        atomic::{AtomicUsize, Ordering},
        Arc,
    };
    use std::time::Duration;

    fn metadata(public_ip: Option<&str>) -> DetectedVmMetadata {
        DetectedVmMetadata {
            provider: "test".to_owned(),
            vm_id: "vm-test".to_owned(),
            region_or_zone: "test-region".to_owned(),
            resource_group: None,
            subscription_id: None,
            public_ip: public_ip.map(str::to_owned),
        }
    }

    #[test]
    fn registration_requires_public_ip_and_formats_ipv6() {
        assert_eq!(registration_target(8000, Some(&metadata(None))), None);
        assert_eq!(
            registration_target(8000, Some(&metadata(Some("2001:db8::1")))),
            Some("http://[2001:db8::1]:8000".to_owned())
        );
    }

    #[tokio::test]
    async fn registration_retries_transient_server_errors() {
        let attempts = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route(
            "/register",
            post({
                let attempts = Arc::clone(&attempts);
                move || {
                    let attempts = Arc::clone(&attempts);
                    async move {
                        if attempts.fetch_add(1, Ordering::SeqCst) == 0 {
                            StatusCode::SERVICE_UNAVAILABLE
                        } else {
                            StatusCode::OK
                        }
                    }
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let register_url = format!("http://{}/register", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(1))
            .build()
            .unwrap();

        register_with_proxy(
            client,
            register_url,
            "http://127.0.0.1:8000".to_owned(),
            None,
            Duration::from_millis(1),
        )
        .await;

        assert_eq!(attempts.load(Ordering::SeqCst), 2);
        server.abort();
    }
}
