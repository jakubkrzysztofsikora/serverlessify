# Qwen4-35B-A3B on a Scaleway GPU, powered on demand

A GPU server that is off costs only its volume. `serverlessify proxy` powers it on when a chat completion arrives, shows progress to the client during the cold start, and powers it off after the idle timeout.

## What gets created

`provision.py` creates, idempotently by name, a security group with no inbound allow rules, one `RTX6000B-1-96G` server (96 GB, €2.88/h while on, GPU OS image with Docker and the NVIDIA runtime) with a reserved flexible IPv4 and a 200 GB root volume, and `~/.config/serverlessify/qwen4.env` (0600) with the vLLM API key. Resource ids go to `~/.config/serverlessify/qwen4-resources.json`. `cloud-init.yaml.tmpl` runs `vllm/vllm-openai:qwen4` under systemd, serving `Qwen/Qwen4-35B-A3B-FP8` as `qwen4-35b` on port 8000, bearer-protected except `/health`, and adds a failsafe timer that powers the guest off after 60 minutes without traffic (or 45 minutes of unhealthy uptime).

## Run it

```sh
TAILSCALE_AUTHKEY=... ./provision.py   # creates the resources, starts the server once, waits until it joins the tailnet
scw instance server stop <server_id> zone=fr-par-2 -w    # let serverlessify own on/off from here

cargo build --release
D=~/.local/share/serverlessify && mkdir -p $D
cp ../../target/release/serverlessify macos/run-qwen4-proxy.sh macos/guard-qwen4.sh $D/
for n in com.jakub.serverlessify-qwen4 com.jakub.serverlessify-qwen4-guard; do
  sed "s#__HOME__#$HOME#g" macos/$n.plist.tmpl > ~/Library/LaunchAgents/$n.plist
  launchctl bootstrap gui/$(id -u) ~/Library/LaunchAgents/$n.plist
done
```

The proxy listens on `127.0.0.1:8130`. `run-qwen4-proxy.sh` reads the vLLM key from `qwen4.env` and the Scaleway key from `scw config get secret-key` at start and stores neither. It sets a 900 s idle timeout, a 900 s cold-start limit, a 10 s status interval, `--wake-on-completions-only`, and the default 2 h daily limit (`SERVERLESSIFY_DAILY_LIMIT_HOURS` overrides, usage kept in `~/.config/serverlessify/qwen4-daily.json`).

Fallback chain (ordered): when Scaleway reports the GPU out of stock or the daily limit is reached, completions go to the abliterated BF16 Modal app `https://circit-io--qwen4-abliterated-vllm-serve.us-east.modal.run` (`serve_qwen4_abliterated.py` on profile `circit-io`), model `qwen4-35b`. Non-2xx / transport failure advances to the next entry; responses include `x-serverlessify-fallback-index`. The stock FP8 `https://east-empire-company--qwen4-modal-vllm-serve[.us-east].modal.run` returned 404 on 2026-12-09, so it is not in the default chain; set `SERVERLESSIFY_FALLBACK_URL` to re-add it once its deployment is fixed.

Modal scales a container to zero 60 s after its last request, and a cold boot outlasts the edge request timeout. `SERVERLESSIFY_FALLBACK_KEEPALIVE_SECS` (default here 45) pings `<fallback>/health` for every fallback that served a request within the last `SERVERLESSIFY_FALLBACK_KEEPALIVE_IDLE_SECS` (default 900), so a working session keeps it warm and an unused one still turns off. Keep-alive traffic bills GPU time for that window.

Point a client at `http://127.0.0.1:8130/v1` with no credentials; the proxy adds the bearer. For omp, add this to `~/.omp/agent/models.yml`:

```yaml
  scaleway:
    api: openai-completions
    baseUrl: http://127.0.0.1:8130/v1
    auth: none
    models:
    - id: qwen4-35b
      api: openai-completions
      baseUrl: http://127.0.0.1:8130/v1
      reasoning: true
      contextWindow: 262144
      maxTokens: 32768
      supportsTools: true
      compat:
        thinkingFormat: openai
        supportsReasoningEffort: true
        reasoningDisableMode: none-effort
        supportsDeveloperRole: false
        maxTokensField: max_tokens
        streamFirstEventTimeoutMs: 900000
        streamIdleTimeoutMs: 900000
```

Status lines arrive as the model's thinking, so omp's stream watchdogs see an event every 10 s; the raised timeouts are a second safeguard.

## Billing

- Only the API `poweroff` action releases compute. A server powered off from inside the guest sits in state `stopped in place` and keeps billing. The VM's own idle failsafe does that, so `guard-qwen4.sh` runs every 5 minutes and turns `stopped in place` into an API stop.
- A cold start from `stopped` takes about 2.5 minutes: the provider reports `running` after about 30 s, vLLM answers `/health` after about 135 s.
- `GET /_serverlessify/status` reports the lifecycle and never wakes the VM.

## Network: tailnet only

The security group has no inbound allow rules and `provision.py` removes any it finds. The VM joins the tailnet at boot from cloud-init using `TAILSCALE_AUTHKEY` (written 0600, shredded after `tailscale up`), and `provision.py` records its `100.x` address as `tailnet_ip` (the proxy target) in `qwen4-resources.json`, separate from the unreachable `public_ip`. If the VM never joins, it exits non-zero and leaves the file unchanged; `--no-start` preserves the existing `tailnet_ip`. Reach the VM over the tailnet only. Inference stays bearer-protected; vLLM's `/health`, `/metrics`, `/version` and `/load` are unauthenticated and rely on the tailnet boundary. Never reopen public ports.

