# serverlessify

Keep VM/GPU compute off until requests arrive. A small HTTP proxy wakes Azure or Scaleway VMs or a Kaggle kernel, waits for health checks, forwards traffic, then deallocates after a configurable idle window.

The proxy stays online; the workload VM does not. This avoids always-on compute charges while keeping one stable HTTP endpoint. Disk and reserved-IP charges may remain.

## Quick start

Run the proxy where it can reach the cloud API and VM:

```sh
export SCW_SECRET_KEY='...'
export SCW_ZONE='fr-par-1'
export SCW_SERVER_ID='...'
export SERVERLESSIFY_ADMIN_TOKEN='...'
export SERVERLESSIFY_PROXY_TOKEN='...'

serverlessify proxy \
  --provider scaleway \
  --listen 0.0.0.0:8080 \
  --target-url http://203.0.113.10:8000 \
  --health-path /health \
  --idle-timeout-secs 600 \
  --cold-start-timeout-secs 900
```

On the VM, run the service and register its port:

```sh
export SERVERLESSIFY_PROXY_REGISTER_URL='http://proxy.private:8080/_serverlessify/register'
export SERVERLESSIFY_ADMIN_TOKEN='...'

serverlessify wrap --port 8000 -- ./my-service
```

Send requests through the proxy:

```sh
curl -H "x-serverlessify-proxy-token: $SERVERLESSIFY_PROXY_TOKEN" \
  http://proxy.private:8080/v1/models
```

The example uses plain HTTP, which exposes prompts and authorization headers. Keep both network hops private, or encrypt them:

- `--tls-cert-file` and `--tls-key-file` (`SERVERLESSIFY_TLS_CERT_FILE`, `SERVERLESSIFY_TLS_KEY_FILE`) serve HTTPS with TLS 1.2 or 1.3. Both options may name one PEM file. Restart the proxy after you replace the certificate.
- `--upstream-ca-file` (`SERVERLESSIFY_UPSTREAM_CA_FILE`) trusts only the certificates in that PEM file for the VM, not the public authorities. The target URL must use `https://` and match a name in the VM's certificate. A self-signed certificate works unless it is marked as an authority: create it with `basicConstraints=CA:FALSE`, because `openssl req -x509` adds `CA:TRUE` by default. A refused certificate is logged as an error.

## Behavior

- Cold `POST /v1/chat/completions` streams emit progress to keep client watchdogs alive. Legacy `/v1/completions` waits silently, then relays upstream SSE.

- Other requests wait for readiness and keep the upstream HTTP status.

- `GET /_serverlessify/status` reports lifecycle, cold-start phase, active requests, and idle time without waking the VM.

- `--wake-on-completions-only` lets only `POST …/chat/completions` and `…/completions` start a stopped VM or reset the idle timer. Other requests get `503` while the VM is off; while it runs they are forwarded but never extend its life, so a periodic probe cannot keep a paid VM on.

- `--wake-on-model-metadata` (`SERVERLESSIFY_WAKE_ON_MODEL_METADATA`, off by default) adds one exception: authenticated `GET /model-metadata` can start the VM and reset its idle timer. It requires `--wake-on-completions-only` and a nonblank `--proxy-token`, even on loopback. Send `x-serverlessify-proxy-token` on each request. While the VM starts, the proxy returns `503` with `Retry-After: 5`; retry after five seconds to get the upstream metadata once ready. `HEAD`, trailing slashes, health checks and model discovery remain passive.

- `--daily-limit-hours` (default `2`, `0` disables) caps how long the VM may be on per UTC day. Billed time counts from an accepted power-on until the VM is confirmed stopped. At the limit the proxy stops a running VM, even with requests in flight, and answers `503 Daily VM limit of 2h00m reached…` until `00:00 UTC`. `--daily-state-file` keeps the day's usage across proxy restarts; without it a restart resets the count. If that file cannot be read, the proxy acts as if the limit were reached until you repair or remove the file and restart. `GET /_serverlessify/status` reports `daily_limit_secs`, `daily_used_secs` and `daily_remaining_secs`.

- `--fallback-url` (env `SERVERLESSIFY_FALLBACK_URL`) is a comma-separated ordered chain of OpenAI-compatible base URLs used when the VM cannot be used: the provider reports `out_of_stock` on power-on, or the daily limit is reached. Each entry is tried left-to-right; transport failures and non-2xx responses advance to the next. `--fallback-model` replaces the request's `model` on every entry; `--fallback-bearer` is the only credential sent (the client's key and the VM bearer are never forwarded). The sender follows Modal 303/307/308 attempt redirects for up to 900 seconds per entry, then relays the ready response. Streaming clients first get a status note, then the fallback's stream. Fallback answers carry `x-serverlessify-fallback: 1` and `x-serverlessify-fallback-index` (0-based). Other failures (health timeout, API errors) are not rerouted.

- `--proxy-token` protects proxied routes and `GET /_serverlessify/status`; `POST /_serverlessify/register` uses `--admin-token`. `--proxy-token-header` renames its header for clients that already send a shared secret; a custom header is also forwarded upstream.
- `--fallback-keepalive-secs` (default `0`, disabled) pings `<entry>/health` every N seconds for each fallback that served a request within the last `--fallback-keepalive-idle-secs` (default `900`). A serverless upstream such as Modal scales to zero 60 s after its last request and cold boots past the edge timeout, so this keeps a used fallback warm and lets it turn off again once the idle window lapses. Keep-alive traffic bills the upstream's runtime.
- Without a proxy token, the proxy binds only to loopback addresses. Requests also need a loopback or `localhost` `Host`, no `Origin`, and absent or `none` `Sec-Fetch-Site`.
- `--upstream-bearer` replaces the client `Authorization` header.
- `--strict-upstream` (`SERVERLESSIFY_STRICT_UPSTREAM`, off by default) is for a private model behind another gateway. It requires `--wake-on-completions-only` and nonblank `--upstream-bearer` and `--proxy-token` values, and refuses fallbacks and `--admin-token`.
  - The VM is ready only when `--health-path` answers `200` to the upstream bearer, without a redirect. Choose a path that checks the bearer: vLLM protects `/v1/models` but not `/health`.
  - While the VM starts, every waking request gets `503` with `Retry-After: 5`, including streams. No progress text is added.
  - A refused upstream bearer, a used Azure deployment or a closed activation window gets `424`. Retrying does not help; the configuration must change.
  - The upstream receives only `Accept`, `Accept-Encoding`, `Content-Length`, `Content-Type`, `traceparent`, `tracestate`, `X-Request-Id` and the upstream bearer. `--forward-header` (`SERVERLESSIFY_FORWARD_HEADERS`) adds a comma-separated list of names; `Authorization`, `Cookie` and the proxy's own headers cannot be added. Requests with a query string get `400`.

Scaleway's guest state `stopped in place` still incurs compute charges. The proxy uses API `poweroff` to release compute; storage and reserved IP charges may remain.

## GitHub Actions jobs on Runpod

`serverlessify gha-runner` gives each queued job with a chosen `runs-on` label its own Runpod pod. The pod runs one job and is deleted.

```sh
export GITHUB_TOKEN='...' RUNPOD_API_KEY='...'

serverlessify gha-runner \
  --repo owner/name \
  --label heavy \
  --image ghcr.io/actions/actions-runner:2.339.1 \
  --compute cpu3g:8 \
  --max-job-minutes 120 \
  --max-hourly-usd 0.40 \
  --daily-limit-usd 5 \
  --state-file /state/usage.json
```

- `--compute` takes a CPU flavor with a vCPU count or a GPU name. Repeat it to add fallbacks for when Runpod has no capacity.

- `--data-center` limits where pods start, for example `EU-RO-1`. Repeat it to allow more. Without it Runpod may pick another continent, which makes large transfers slow.

- Pods run in the secure cloud only. The GitHub and Runpod tokens never reach a pod; it gets a runner registration that works once.

- The job ends at `--max-job-minutes`, inside the pod, even when the controller is down. The pod then deletes itself. The controller also deletes pods that are finished, overdue, or without a job for 15 minutes.

- No pod starts if its longest possible run could pass `--daily-limit-usd` for the UTC day. Jobs wait in the GitHub queue instead.

- Set `SERVERLESSIFY_GHA_ALERT_URL` to hear about stuck jobs. When jobs wait for 15 minutes and no pod runs, or the checks keep failing that long, the controller sends one POST with `{"text": "..."}`. This fits Slack webhooks and `https://api.telegram.org/bot<token>/sendMessage?chat_id=<id>`.

- `runs-on` must be exactly the one label. A job that asks for more labels gets no pod.

- The controller touches only pods named `gha-<owner>-<name>-<label>-<time>-<number>`. Run one controller per repository and label, and keep its state file on persistent storage; a second one on the same file refuses to start.

- Runpod pods cannot run Docker, so jobs that build images or start containers need another runner.

## Provider access

Scaleway requires `SCW_SECRET_KEY`, `SCW_ZONE`, and `SCW_SERVER_ID`. Azure requires `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_SUBSCRIPTION_ID`, `AZURE_RESOURCE_GROUP`, and `AZURE_VM_NAME`.

The proxy needs permission to read VM status and public IP, start the VM, and deallocate it.

Azure can also run without a client secret and without starting the VM directly. `--strict-upstream` on Azure requires all of these options:

- `--azure-managed-identity` (`SERVERLESSIFY_AZURE_MANAGED_IDENTITY`) signs in as the user-assigned identity in `AZURE_CLIENT_ID` through the VM metadata service. `AZURE_TENANT_ID` is not needed, and a configured `AZURE_CLIENT_SECRET` stops the proxy from starting. There is no other sign-in to fall back to.
- `--azure-deployment-name` and `--azure-deployment-file` create the VM through one resource-manager deployment instead of starting it. The file holds the deployment request body in `Incremental` mode. Each name works once: after the VM stops, prepare a new deployment, VM name and target before the next wake. This needs permission to write that deployment and the resources in it instead of permission to start the VM. The VM is not deallocated while Azure is still creating it, because Azure ignores that request and keeps billing. These options require `--strict-upstream`.
- `--window-file` (`SERVERLESSIFY_WINDOW_FILE`) and `--window` (`SERVERLESSIFY_WINDOW`) name the record that permits that one start and the window in it. Without a readable record that matches the window, VM and deployment name, the proxy starts nothing. It also requires `--daily-state-file`, unless the daily limit is off.

### Activation windows

An activation window permits one start of one VM until one cutoff. Keep its file on a local disk that survives restarts.

```bash
serverlessify window open --file /var/lib/serverlessify/window.json \
  --window w-2026-01-05 --operation dep-w-2026-01-05 --cutoff 1767628800 \
  --vm /subscriptions/SUB/resourceGroups/GROUP/providers/Microsoft.Compute/virtualMachines/vm-w-2026-01-05
serverlessify window show --file /var/lib/serverlessify/window.json
serverlessify window revoke --file /var/lib/serverlessify/window.json --window w-2026-01-05
```

- The cutoff is in Unix seconds, at most 24 hours ahead, and cannot be changed. At the cutoff, running requests end with an error and the VM is stopped, also after a proxy restart.
- A start is refused when less than `--cold-start-timeout-secs` is left before the cutoff or in the daily limit.
- `revoke` refuses new requests and starts, lets accepted requests finish until the cutoff, and then stops the VM. It cannot be undone.
- The record is saved as `pending` before the deployment is sent. If the reply is lost, the proxy looks the deployment up by its name, also after a restart. While Azure does not know the deployment, nothing is sent again, callers get `424` and an error is logged.
- `stopped_at` is written only after the deployment has ended and Azure then reports the VM as deallocated or gone.
- A window name, deployment name and VM work once. Closed windows are kept next to the file as `<file>.<window>.closed`; do not delete them, because they block reused names. A new window opens only after every earlier window has `stopped_at`, or was closed without a start. A `pending` window that Azure does not know has no override, because its deployment can still arrive. Renaming the file does not help.
- `GET /_serverlessify/status` returns the record as `window`.

### Kaggle kernels

`--provider kaggle` runs a Kaggle kernel as the backend. It requires `KAGGLE_API_TOKEN`, `KAGGLE_KERNEL_DIR` (a `kaggle kernels push` directory), `KAGGLE_STOP_URL`, and `KAGGLE_STOP_TOKEN`.

- Each wake pushes the kernel from `KAGGLE_KERNEL_DIR`. Push it once by hand first: Kaggle reports no status for a kernel that does not exist.
- The kernel must publish its service at `--target-url`, for example through a tunnel.
- The kernel must end its session on `POST KAGGLE_STOP_URL` with a valid `x-serverlessify-token`. Kaggle's API does not expose the session id its cancel call needs.
- Kaggle ends any session after `KAGGLE_SESSION_TIMEOUT_SECS` (default `7200`).

## Container image

```sh
docker build -t serverlessify .
```

## Build and test

```sh
cargo build --release
cargo test
```

MIT license. See [LICENSE](LICENSE).

