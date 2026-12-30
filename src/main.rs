mod budget;
mod cloud;
mod durable;
mod gha_runner;
mod proxy;
mod tls;
mod window;
mod wrapper;

use clap::{Parser, Subcommand, ValueEnum};
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;
use tracing_subscriber::EnvFilter;

use crate::cloud::azure::{AzureConfig, AzureCredential, AzureDeployment, AzureProvider};
use crate::cloud::kaggle::{KaggleConfig, KaggleProvider, KAGGLE_API_BASE};
use crate::cloud::scaleway::{ScalewayConfig, ScalewayProvider};
use crate::cloud::CloudProvider;
use crate::window::Window;

#[derive(Parser, Debug)]
#[command(
    name = "serverlessify",
    version,
    about = "Lightweight scale-to-zero wrapper & wake-proxy for Azure and Scaleway VMs and Kaggle kernels"
)]
struct Cli {
    #[command(subcommand)]
    command: Commands,
}

#[derive(ValueEnum, Clone, Debug)]
enum ProviderKind {
    Azure,
    Scaleway,
    Kaggle,
}

#[derive(Subcommand, Debug)]
enum WindowCommand {
    /// Permit one VM start until a cutoff; the previous window must be finished
    Open {
        #[arg(long)]
        file: PathBuf,
        /// New name for this window
        #[arg(long)]
        window: String,
        /// Resource ID of the VM this window creates
        #[arg(long)]
        vm: String,
        /// Deployment name that creates the VM
        #[arg(long)]
        operation: String,
        /// Unix seconds when requests end and the VM stops, at most 24 hours ahead
        #[arg(long)]
        cutoff: u64,
    },
    /// Refuse every later start and stop the VM after its current requests
    Revoke {
        #[arg(long)]
        file: PathBuf,
        #[arg(long)]
        window: String,
    },
    /// Print the window record
    Show {
        #[arg(long)]
        file: PathBuf,
    },
}

#[derive(Subcommand, Debug)]
enum Commands {
    /// Manage the activation window of a one-time Azure VM
    Window {
        #[command(subcommand)]
        command: WindowCommand,
    },
    /// Wrap a service/API/LLM on a VM, auto-detect cloud metadata, and supervise the process
    Wrap {
        /// Local port your wrapped service listens on
        #[arg(long, default_value_t = 8000)]
        port: u16,

        /// Optional proxy registration endpoint (e.g., http://proxy:8080/_serverlessify/register)
        #[arg(long, env = "SERVERLESSIFY_PROXY_REGISTER_URL")]
        proxy_register_url: Option<String>,

        /// Optional shared secret for authenticating with the proxy registration endpoint
        #[arg(long, env = "SERVERLESSIFY_ADMIN_TOKEN", hide_env_values = true)]
        admin_token: Option<String>,

        /// Restart delay in seconds if the wrapped process exits unexpectedly
        #[arg(long, default_value_t = 3)]
        restart_delay_secs: u64,

        /// The command and arguments to run (after `--`)
        #[arg(last = true, required = true)]
        cmd: Vec<String>,
    },

    /// Run each queued GitHub Actions job with a given label on its own Runpod pod
    GhaRunner {
        /// Repository whose jobs are served, as owner/name
        #[arg(long, env = "SERVERLESSIFY_GHA_REPO")]
        repo: String,

        /// The runs-on label that selects jobs
        #[arg(long, env = "SERVERLESSIFY_GHA_LABEL")]
        label: String,

        /// Token that may read Actions and register runners in the repository
        #[arg(long, env = "GITHUB_TOKEN", hide_env_values = true)]
        github_token: String,

        #[arg(long, env = "RUNPOD_API_KEY", hide_env_values = true)]
        runpod_api_key: String,

        /// Image with the GitHub Actions runner in its working directory
        #[arg(long, env = "SERVERLESSIFY_GHA_IMAGE")]
        image: String,

        /// CPU flavor with vCPU count (cpu3g:8) or a GPU name (NVIDIA L4); repeat to add fallbacks
        #[arg(long, required = true, value_parser = gha_runner::parse_compute)]
        compute: Vec<serde_json::Value>,

        /// Runpod data center a pod may start in (EU-RO-1); repeat to allow more, omit for any
        #[arg(long = "data-center")]
        data_centers: Vec<String>,

        /// Container disk in GB, erased with the pod
        #[arg(long, default_value_t = 60)]
        disk_gb: u32,

        #[arg(long, default_value_t = 1)]
        max_pods: usize,

        /// A pod older than this is stopped and deleted, even with a job on it
        #[arg(long, default_value_t = 120, value_parser = clap::value_parser!(u64).range(1..))]
        max_job_minutes: u64,

        /// Pods that cost more per hour are deleted at once
        #[arg(long)]
        max_hourly_usd: f64,

        /// No pod starts if its longest possible run could pass this sum for the UTC day
        #[arg(long)]
        daily_limit_usd: f64,

        /// File that keeps the day's spending across restarts
        #[arg(long, env = "SERVERLESSIFY_GHA_STATE_FILE")]
        state_file: PathBuf,

        #[arg(long, default_value_t = 30)]
        poll_secs: u64,

        /// Address that gets a POST of {"text": "..."} when waiting jobs get no pod for 15 minutes
        #[arg(long, env = "SERVERLESSIFY_GHA_ALERT_URL", hide_env_values = true)]
        alert_url: Option<String>,
    },

    /// Run the always-on scale-to-zero wake proxy
    Proxy {
        /// Address to bind the proxy server
        #[arg(long, default_value = "127.0.0.1:8080", env = "SERVERLESSIFY_LISTEN")]
        listen: SocketAddr,

        /// PEM certificate chain; serves HTTPS instead of HTTP
        #[arg(long, requires = "tls_key_file", env = "SERVERLESSIFY_TLS_CERT_FILE")]
        tls_cert_file: Option<PathBuf>,

        /// PEM private key of that certificate; may be the same file
        #[arg(long, requires = "tls_cert_file", env = "SERVERLESSIFY_TLS_KEY_FILE")]
        tls_key_file: Option<PathBuf>,

        /// PEM certificates that alone are trusted for the upstream, which must then use HTTPS
        #[arg(long, env = "SERVERLESSIFY_UPSTREAM_CA_FILE")]
        upstream_ca_file: Option<PathBuf>,

        /// Target VM cloud provider
        #[arg(long, value_enum, env = "SERVERLESSIFY_PROVIDER")]
        provider: ProviderKind,

        /// Upstream URL of the wrapped service on the VM (e.g., http://20.1.2.3:8000)
        #[arg(long, env = "SERVERLESSIFY_TARGET_URL")]
        target_url: String,

        /// Health check path polled during cold start (e.g., /health or /)
        #[arg(long, default_value = "/", env = "SERVERLESSIFY_HEALTH_PATH")]
        health_path: String,

        /// Seconds of inactivity before shutting down / deallocating the VM
        #[arg(long, default_value_t = 600, env = "SERVERLESSIFY_IDLE_TIMEOUT_SECS")]
        idle_timeout_secs: u64,

        /// Maximum seconds to wait for cold-start readiness or provider-confirmed shutdown
        #[arg(
            long,
            default_value_t = 180,
            env = "SERVERLESSIFY_COLD_START_TIMEOUT_SECS"
        )]
        cold_start_timeout_secs: u64,

        /// Optional shared secret required for dynamic VM registration
        #[arg(long, env = "SERVERLESSIFY_ADMIN_TOKEN", hide_env_values = true)]
        admin_token: Option<String>,
        /// Token required for proxy requests on non-loopback listeners
        #[arg(long, env = "SERVERLESSIFY_PROXY_TOKEN", hide_env_values = true)]
        proxy_token: Option<String>,

        /// Header that carries the proxy token; a custom header is also forwarded upstream
        #[arg(
            long,
            default_value = "x-serverlessify-proxy-token",
            env = "SERVERLESSIFY_PROXY_TOKEN_HEADER"
        )]
        proxy_token_header: http::HeaderName,

        /// Bearer token the proxy sends upstream in place of the client's Authorization header
        #[arg(long, env = "SERVERLESSIFY_UPSTREAM_BEARER", hide_env_values = true)]
        upstream_bearer: Option<String>,

        /// Seconds between cold-start status chunks sent to streaming chat clients
        #[arg(long, default_value_t = 10, env = "SERVERLESSIFY_STATUS_INTERVAL_SECS")]
        status_interval_secs: u64,

        /// Only POST chat/text completions start a stopped VM; other requests get 503 until it runs
        #[arg(long, env = "SERVERLESSIFY_WAKE_ON_COMPLETIONS_ONLY")]
        wake_on_completions_only: bool,

        /// Also wake on GET /model-metadata; requires --wake-on-completions-only and --proxy-token
        #[arg(long, env = "SERVERLESSIFY_WAKE_ON_MODEL_METADATA")]
        wake_on_model_metadata: bool,

        /// Ready only after an authenticated 200 from the health path; no fallbacks, no
        /// registration, and only a fixed set of request headers reaches the upstream
        #[arg(long, env = "SERVERLESSIFY_STRICT_UPSTREAM")]
        strict_upstream: bool,

        /// Comma-separated request headers that --strict-upstream also sends to the upstream
        #[arg(
            long = "forward-header",
            value_delimiter = ',',
            env = "SERVERLESSIFY_FORWARD_HEADERS"
        )]
        forward_headers: Vec<String>,

        /// Maximum hours per UTC day the VM may be on (billed time); 0 disables the limit
        #[arg(long, default_value_t = 2.0, env = "SERVERLESSIFY_DAILY_LIMIT_HOURS")]
        daily_limit_hours: f64,

        /// File that keeps the day's used time across proxy restarts
        #[arg(long, env = "SERVERLESSIFY_DAILY_STATE_FILE")]
        daily_state_file: Option<PathBuf>,

        /// Comma-separated OpenAI-compatible base URLs tried in order while the VM cannot start
        /// (out of stock) or the daily limit is reached; each failure advances to the next
        #[arg(long, env = "SERVERLESSIFY_FALLBACK_URL")]
        fallback_url: Option<String>,

        /// Bearer token sent to every fallback URL
        #[arg(long, env = "SERVERLESSIFY_FALLBACK_BEARER", hide_env_values = true)]
        fallback_bearer: Option<String>,

        /// Model name substituted into every fallback request
        #[arg(long, env = "SERVERLESSIFY_FALLBACK_MODEL")]
        fallback_model: Option<String>,

        /// Seconds between keep-alive pings to recently used fallbacks; 0 disables them.
        /// Keeps a serverless upstream (Modal, Lambda) from scaling to zero between requests.
        #[arg(
            long,
            default_value_t = 0,
            env = "SERVERLESSIFY_FALLBACK_KEEPALIVE_SECS"
        )]
        fallback_keepalive_secs: u64,

        /// Seconds a fallback keeps receiving keep-alive pings after its last client request.
        #[arg(
            long,
            default_value_t = 900,
            env = "SERVERLESSIFY_FALLBACK_KEEPALIVE_IDLE_SECS"
        )]
        fallback_keepalive_idle_secs: u64,

        // --- Azure Settings ---
        #[arg(long, env = "AZURE_TENANT_ID")]
        azure_tenant_id: Option<String>,
        #[arg(long, env = "AZURE_CLIENT_ID")]
        azure_client_id: Option<String>,
        #[arg(long, env = "AZURE_CLIENT_SECRET", hide_env_values = true)]
        azure_client_secret: Option<String>,
        #[arg(long, env = "AZURE_SUBSCRIPTION_ID")]
        azure_subscription_id: Option<String>,
        #[arg(long, env = "AZURE_RESOURCE_GROUP")]
        azure_resource_group: Option<String>,
        #[arg(long, env = "AZURE_VM_NAME")]
        azure_vm_name: Option<String>,
        /// Sign in as the managed identity AZURE_CLIENT_ID; refuses a configured client secret
        #[arg(long, env = "SERVERLESSIFY_AZURE_MANAGED_IDENTITY")]
        azure_managed_identity: bool,
        /// Create the VM through this one-time deployment name instead of starting it
        #[arg(long, env = "SERVERLESSIFY_AZURE_DEPLOYMENT_NAME")]
        azure_deployment_name: Option<String>,
        /// JSON request body of that deployment
        #[arg(long, env = "SERVERLESSIFY_AZURE_DEPLOYMENT_FILE")]
        azure_deployment_file: Option<PathBuf>,
        /// Record of the activation window that permits that deployment; see `window open`
        #[arg(long, env = "SERVERLESSIFY_WINDOW_FILE")]
        window_file: Option<PathBuf>,
        /// Name of the only window in that file this proxy may use
        #[arg(long, env = "SERVERLESSIFY_WINDOW")]
        window: Option<String>,

        // --- Scaleway Settings ---
        #[arg(long, env = "SCW_SECRET_KEY", hide_env_values = true)]
        scw_secret_key: Option<String>,
        #[arg(long, env = "SCW_ZONE")]
        scw_zone: Option<String>,
        #[arg(long, env = "SCW_SERVER_ID")]
        scw_server_id: Option<String>,

        // --- Kaggle Settings ---
        #[arg(long, env = "KAGGLE_API_TOKEN", hide_env_values = true)]
        kaggle_api_token: Option<String>,
        /// Directory with kernel-metadata.json and its code file
        #[arg(long, env = "KAGGLE_KERNEL_DIR")]
        kaggle_kernel_dir: Option<PathBuf>,
        /// URL served by the kernel that ends its own session
        #[arg(long, env = "KAGGLE_STOP_URL")]
        kaggle_stop_url: Option<String>,
        /// Sent to the stop URL as x-serverlessify-token
        #[arg(long, env = "KAGGLE_STOP_TOKEN", hide_env_values = true)]
        kaggle_stop_token: Option<String>,
        /// Hard limit after which Kaggle ends a session on its own
        #[arg(long, default_value_t = 7200, env = "KAGGLE_SESSION_TIMEOUT_SECS")]
        kaggle_session_timeout_secs: u64,
    },
}

#[derive(Default)]
struct AzureArgs {
    tenant_id: Option<String>,
    client_id: Option<String>,
    client_secret: Option<String>,
    subscription_id: Option<String>,
    resource_group: Option<String>,
    vm_name: Option<String>,
    managed_identity: bool,
    deployment_name: Option<String>,
    deployment_file: Option<PathBuf>,
    window_file: Option<PathBuf>,
    window: Option<String>,
    start_secs: u64,
}

fn azure_config(args: AzureArgs, strict: bool) -> Result<AzureConfig, String> {
    let need = |value: Option<String>, name: &str| {
        value
            .filter(|v| !v.trim().is_empty())
            .ok_or_else(|| format!("{name} is required"))
    };
    let client_id = need(args.client_id, "AZURE_CLIENT_ID")?;
    let credential = if args.managed_identity {
        if args.client_secret.is_some_and(|secret| !secret.is_empty()) {
            return Err("a managed identity cannot be combined with AZURE_CLIENT_SECRET".into());
        }
        AzureCredential::ManagedIdentity { client_id }
    } else {
        AzureCredential::ClientSecret {
            tenant_id: need(args.tenant_id, "AZURE_TENANT_ID")?,
            client_id,
            client_secret: need(args.client_secret, "AZURE_CLIENT_SECRET")?,
        }
    };
    let subscription_id = need(args.subscription_id, "AZURE_SUBSCRIPTION_ID")?;
    let resource_group = need(args.resource_group, "AZURE_RESOURCE_GROUP")?;
    let vm_name = need(args.vm_name, "AZURE_VM_NAME")?;
    let deployment = match (
        args.deployment_name,
        args.deployment_file,
        args.window_file,
        args.window,
    ) {
        (None, None, None, None) => None,
        (Some(name), Some(file), Some(path), Some(window)) => {
            let text = std::fs::read_to_string(&file)
                .map_err(|error| format!("cannot read {}: {error}", file.display()))?;
            let request: serde_json::Value = serde_json::from_str(&text)
                .map_err(|error| format!("{} is not JSON: {error}", file.display()))?;
            if request["properties"]["mode"] != "Incremental" {
                return Err("the deployment request must use Incremental mode".into());
            }
            if name.is_empty()
                || !name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || "-_.".contains(c))
            {
                return Err("the deployment name is not valid".into());
            }
            let window = Arc::new(Window {
                path,
                window,
                vm: format!(
                    "/subscriptions/{subscription_id}/resourceGroups/{resource_group}\
                     /providers/Microsoft.Compute/virtualMachines/{vm_name}"
                ),
                operation_id: name.clone(),
                start_secs: args.start_secs,
            });
            Some(AzureDeployment {
                name,
                request,
                window,
            })
        }
        _ => {
            return Err(
                "the deployment name, its file, --window-file and --window go together".into(),
            );
        }
    };
    if strict != deployment.is_some() || strict && !args.managed_identity {
        return Err(
            "--strict-upstream on Azure requires a managed identity and a named deployment, \
             and a named deployment requires --strict-upstream"
                .into(),
        );
    }
    Ok(AzureConfig {
        credential,
        subscription_id,
        resource_group,
        vm_name,
        deployment,
    })
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    tracing_subscriber::fmt()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let cli = Cli::parse();

    match cli.command {
        Commands::Window { command } => {
            let record = match command {
                WindowCommand::Open {
                    file,
                    window,
                    vm,
                    operation,
                    cutoff,
                } => window::open(&file, &window, &vm, &operation, cutoff),
                WindowCommand::Revoke { file, window } => window::revoke(&file, &window),
                WindowCommand::Show { file } => window::load(&file),
            }?;
            println!("{}", serde_json::to_string_pretty(&record)?);
        }
        Commands::Wrap {
            port,
            proxy_register_url,
            admin_token,
            restart_delay_secs,
            cmd,
        } => {
            wrapper::run_wrapper(wrapper::WrapperConfig {
                port,
                proxy_register_url,
                admin_token,
                restart_delay_secs,
                cmd,
            })
            .await?;
        }
        Commands::GhaRunner {
            repo,
            label,
            github_token,
            runpod_api_key,
            image,
            compute,
            data_centers,
            disk_gb,
            max_pods,
            max_job_minutes,
            max_hourly_usd,
            daily_limit_usd,
            state_file,
            poll_secs,
            alert_url,
        } => {
            gha_runner::run(gha_runner::Config {
                github_api: gha_runner::GITHUB_API.to_owned(),
                github_token,
                repo,
                label,
                runpod_api: gha_runner::RUNPOD_API.to_owned(),
                runpod_key: runpod_api_key,
                image,
                compute,
                data_centers,
                disk_gb,
                max_pods,
                max_job_secs: max_job_minutes * 60,
                max_hourly_usd,
                daily_limit_usd,
                state_file,
                poll_secs,
                alert_url,
            })
            .await?;
        }
        Commands::Proxy {
            listen,
            tls_cert_file,
            tls_key_file,
            upstream_ca_file,
            provider,
            target_url,
            health_path,
            idle_timeout_secs,
            cold_start_timeout_secs,
            admin_token,
            proxy_token,
            proxy_token_header,
            upstream_bearer,
            status_interval_secs,
            wake_on_completions_only,
            wake_on_model_metadata,
            strict_upstream,
            forward_headers,
            daily_limit_hours,
            daily_state_file,
            fallback_url,
            fallback_bearer,
            fallback_model,
            fallback_keepalive_secs,
            fallback_keepalive_idle_secs,
            azure_tenant_id,
            azure_client_id,
            azure_client_secret,
            azure_subscription_id,
            azure_resource_group,
            azure_vm_name,
            azure_managed_identity,
            azure_deployment_name,
            azure_deployment_file,
            window_file,
            window: window_id,
            scw_secret_key,
            scw_zone,
            scw_server_id,
            kaggle_api_token,
            kaggle_kernel_dir,
            kaggle_stop_url,
            kaggle_stop_token,
            kaggle_session_timeout_secs,
        } => {
            let mut window = None;
            let cloud_provider: Arc<dyn CloudProvider> = match provider {
                ProviderKind::Azure => {
                    let args = AzureArgs {
                        tenant_id: azure_tenant_id,
                        client_id: azure_client_id,
                        client_secret: azure_client_secret,
                        subscription_id: azure_subscription_id,
                        resource_group: azure_resource_group,
                        vm_name: azure_vm_name,
                        managed_identity: azure_managed_identity,
                        deployment_name: azure_deployment_name,
                        deployment_file: azure_deployment_file,
                        window_file,
                        window: window_id,
                        start_secs: cold_start_timeout_secs,
                    };
                    let config = azure_config(args, strict_upstream)?;
                    window = config.deployment.as_ref().map(|d| Arc::clone(&d.window));
                    Arc::new(AzureProvider::new(config))
                }
                ProviderKind::Scaleway => {
                    let cfg = ScalewayConfig {
                        secret_key: scw_secret_key.expect("SCW_SECRET_KEY is required"),
                        zone: scw_zone.expect("SCW_ZONE is required"),
                        server_id: scw_server_id.expect("SCW_SERVER_ID is required"),
                    };
                    Arc::new(ScalewayProvider::new(cfg))
                }
                ProviderKind::Kaggle => {
                    let cfg = KaggleConfig {
                        api_base: KAGGLE_API_BASE.to_owned(),
                        api_token: kaggle_api_token.expect("KAGGLE_API_TOKEN is required"),
                        kernel_dir: kaggle_kernel_dir.expect("KAGGLE_KERNEL_DIR is required"),
                        stop_url: kaggle_stop_url.expect("KAGGLE_STOP_URL is required"),
                        stop_token: kaggle_stop_token.expect("KAGGLE_STOP_TOKEN is required"),
                        session_timeout_secs: kaggle_session_timeout_secs,
                    };
                    Arc::new(KaggleProvider::new(cfg)?)
                }
            };

            proxy::run_proxy(proxy::ProxyConfig {
                listen,
                tls: tls_cert_file.zip(tls_key_file),
                upstream_ca: upstream_ca_file,
                target_url,
                health_path,
                idle_timeout_secs,
                cold_start_timeout_secs,
                admin_token,
                proxy_token,
                proxy_token_header,
                upstream_bearer,
                status_interval_secs,
                wake_on_completions_only,
                wake_on_model_metadata,
                strict_upstream,
                forward_headers,
                daily_limit_hours,
                daily_state_file,
                fallback_url,
                fallback_bearer,
                fallback_model,
                fallback_keepalive_secs,
                fallback_keepalive_idle_secs,
                provider: cloud_provider,
                window,
            })
            .await?;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{azure_config, AzureArgs, AzureCredential, Cli, Commands};
    use clap::Parser;

    fn azure_args(managed_identity: bool, secret: Option<&str>) -> AzureArgs {
        let text = |value: &str| Some(value.to_owned());
        AzureArgs {
            tenant_id: text("tenant"),
            client_id: text("client"),
            client_secret: secret.map(str::to_owned),
            subscription_id: text("sub"),
            resource_group: text("group"),
            vm_name: text("vm"),
            managed_identity,
            ..AzureArgs::default()
        }
    }

    #[test]
    fn a_managed_identity_never_shares_a_configuration_with_a_client_secret() {
        let error = azure_config(azure_args(true, Some("secret")), false).err();
        assert!(error.unwrap().contains("cannot be combined"));
        let managed = azure_config(azure_args(true, None), false).ok().unwrap();
        assert!(matches!(
            managed.credential,
            AzureCredential::ManagedIdentity { .. }
        ));
        let secret = azure_config(azure_args(false, Some("secret")), false);
        assert!(matches!(
            secret.ok().unwrap().credential,
            AzureCredential::ClientSecret { .. }
        ));
        let missing = azure_config(azure_args(false, None), false).err();
        assert_eq!(missing.unwrap(), "AZURE_CLIENT_SECRET is required");
    }

    #[test]
    fn strict_azure_needs_a_managed_identity_and_a_named_deployment() {
        let file = std::env::temp_dir().join(format!("deployment-{}.json", std::process::id()));
        std::fs::write(&file, r#"{"properties": {"mode": "Incremental"}}"#).unwrap();
        let deployment = |mut args: AzureArgs| {
            args.deployment_name = Some("dep-a".to_owned());
            args.deployment_file = Some(file.clone());
            args.window_file = Some("window.json".into());
            args.window = Some("w1".to_owned());
            args
        };
        let strict_accepts = |args| azure_config(args, true).is_ok();
        let accepted = azure_config(deployment(azure_args(true, None)), true);
        let window = accepted.ok().unwrap().deployment.unwrap().window;
        assert_eq!(window.window, "w1");
        assert_eq!(window.operation_id, "dep-a");
        assert_eq!(
            window.vm,
            "/subscriptions/sub/resourceGroups/group/providers/Microsoft.Compute/virtualMachines/vm"
        );
        assert!(azure_config(deployment(azure_args(true, None)), false).is_err());
        let mut unrecorded = deployment(azure_args(true, None));
        unrecorded.window_file = None;
        assert!(!strict_accepts(unrecorded));
        let mut unbound = deployment(azure_args(true, None));
        unbound.window = None;
        assert!(!strict_accepts(unbound));
        assert!(!strict_accepts(azure_args(true, None)));
        assert!(!strict_accepts(deployment(azure_args(false, Some("s")))));

        let mut escaping = deployment(azure_args(true, None));
        escaping.deployment_name = Some("../other".to_owned());
        assert!(!strict_accepts(escaping));
        std::fs::write(&file, r#"{"properties": {"mode": "Complete"}}"#).unwrap();
        assert!(!strict_accepts(deployment(azure_args(true, None))));
        std::fs::remove_file(&file).unwrap();
    }

    #[test]
    fn proxy_default_bind_is_loopback() {
        let cli = Cli::try_parse_from([
            "serverlessify",
            "proxy",
            "--provider",
            "azure",
            "--target-url",
            "http://127.0.0.1:8000",
        ])
        .unwrap();

        let Commands::Proxy { listen, .. } = cli.command else {
            panic!("expected proxy command");
        };

        assert_eq!(listen, "127.0.0.1:8080".parse().unwrap());
    }

    #[test]
    fn help_redacts_authentication_secrets_from_environment() {
        use clap::CommandFactory;

        let variables = [
            "SERVERLESSIFY_ADMIN_TOKEN",
            "SERVERLESSIFY_PROXY_TOKEN",
            "AZURE_CLIENT_SECRET",
            "SCW_SECRET_KEY",
        ];
        let previous = variables
            .iter()
            .map(|name| (name, std::env::var_os(name)))
            .collect::<Vec<_>>();
        for name in variables {
            std::env::set_var(name, "help-secret-sentinel");
        }

        let mut command = Cli::command();
        let mut help = Vec::new();
        command
            .find_subcommand_mut("wrap")
            .unwrap()
            .write_long_help(&mut help)
            .unwrap();
        command
            .find_subcommand_mut("proxy")
            .unwrap()
            .write_long_help(&mut help)
            .unwrap();
        let help = String::from_utf8(help).unwrap();

        for (name, value) in previous {
            match value {
                Some(value) => std::env::set_var(name, value),
                None => std::env::remove_var(name),
            }
        }

        assert!(!help.contains("help-secret-sentinel"));
    }
}
