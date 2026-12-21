# serverlessify

Keep VM/GPU compute off until requests arrive. A small HTTP proxy wakes Azure or Scaleway VMs, waits for health checks, forwards traffic, then deallocates after a configurable idle window.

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

The example uses plain HTTP. Keep both network hops private or protect them with a trusted encrypted tunnel; HTTP exposes prompts and authorization headers.

## Behavior

- Cold `POST /v1/chat/completions` streams emit progress to keep client watchdogs alive. Legacy `/v1/completions` waits silently, then relays upstream SSE.

- Other requests wait for readiness and keep the upstream HTTP status.

- `GET /_serverlessify/status` reports lifecycle, cold-start phase, active requests, and idle time without waking the VM.

- `--wake-on-completions-only` lets only `POST …/chat/completions` and `…/completions` start a stopped VM or reset the idle timer. Other requests get `503` while the VM is off; while it runs they are forwarded but never extend its life, so a periodic probe cannot keep a paid VM on.

- `--wake-on-model-metadata` (`SERVERLESSIFY_WAKE_ON_MODEL_METADATA`, off by default) adds one exception: authenticated `GET /model-metadata` can start the VM and reset its idle timer. It requires `--wake-on-completions-only` and a nonblank `--proxy-token`, even on loopback. Send `x-serverlessify-proxy-token` on each request. While the VM starts, the proxy returns `503` with `Retry-After: 5`; retry after five seconds to get the upstream metadata once ready. `HEAD`, trailing slashes, health checks and model discovery remain passive.

- `--daily-limit-hours` (default `2`, `0` disables) caps how long the VM may be on per UTC day. Billed time counts from an accepted power-on until the VM is confirmed stopped. At the limit the proxy stops a running VM, even with requests in flight, and answers `503 Daily VM limit of 2h00m reached…` until `00:00 UTC`. `--daily-state-file` keeps the day's usage across proxy restarts; without it a restart resets the count. `GET /_serverlessify/status` reports `daily_limit_secs`, `daily_used_secs` and `daily_remaining_secs`.

- `--fallback-url` (env `SERVERLESSIFY_FALLBACK_URL`) is a comma-separated ordered chain of OpenAI-compatible base URLs used when the VM cannot be used: the provider reports `out_of_stock` on power-on, or the daily limit is reached. Each entry is tried left-to-right; transport failures and non-2xx responses advance to the next. `--fallback-model` replaces the request's `model` on every entry; `--fallback-bearer` is the only credential sent (the client's key and the VM bearer are never forwarded). The sender follows Modal 303/307/308 attempt redirects for up to 900 seconds per entry, then relays the ready response. Streaming clients first get a status note, then the fallback's stream. Fallback answers carry `x-serverlessify-fallback: 1` and `x-serverlessify-fallback-index` (0-based). Other failures (health timeout, API errors) are not rerouted.

- `--proxy-token` protects proxied routes and `GET /_serverlessify/status`; `POST /_serverlessify/register` uses `--admin-token`.
- `--fallback-keepalive-secs` (default `0`, disabled) pings `<entry>/health` every N seconds for each fallback that served a request within the last `--fallback-keepalive-idle-secs` (default `900`). A serverless upstream such as Modal scales to zero 60 s after its last request and cold boots past the edge timeout, so this keeps a used fallback warm and lets it turn off again once the idle window lapses. Keep-alive traffic bills the upstream's runtime.
- Without a proxy token, the proxy binds only to loopback addresses. Requests also need a loopback or `localhost` `Host`, no `Origin`, and absent or `none` `Sec-Fetch-Site`.
- `--upstream-bearer` replaces the client `Authorization` header.

Scaleway's guest state `stopped in place` still incurs compute charges. The proxy uses API `poweroff` to release compute; storage and reserved IP charges may remain.

## Provider access

Scaleway requires `SCW_SECRET_KEY`, `SCW_ZONE`, and `SCW_SERVER_ID`. Azure requires `AZURE_TENANT_ID`, `AZURE_CLIENT_ID`, `AZURE_CLIENT_SECRET`, `AZURE_SUBSCRIPTION_ID`, `AZURE_RESOURCE_GROUP`, and `AZURE_VM_NAME`.

The proxy needs permission to read VM status and public IP, start the VM, and deallocate it.

## Build and test

```sh
cargo build --release
cargo test
```

MIT license. See [LICENSE](LICENSE).

