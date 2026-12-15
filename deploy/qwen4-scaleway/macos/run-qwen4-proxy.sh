#!/bin/bash
# Wake-proxy for the Qwen4-35B GPU VM on Scaleway. Reads secrets at start; stores none.
set -euo pipefail
CONF="$HOME/.config/serverlessify"
BIN="$HOME/.local/share/serverlessify/serverlessify"

set -a
. "$CONF/qwen4.env"
set +a

res() { /usr/bin/python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$CONF/qwen4-resources.json" "$1"; }

export SCW_SECRET_KEY="$(/opt/homebrew/bin/scw config get secret-key)"
export SCW_ZONE="$(res zone)"
export SCW_SERVER_ID="$(res server_id)"
export SERVERLESSIFY_PROVIDER=scaleway
export SERVERLESSIFY_LISTEN=127.0.0.1:8130
export SERVERLESSIFY_TARGET_URL="http://$(res tailnet_ip):$(res vllm_port)"
export SERVERLESSIFY_HEALTH_PATH=/health
export SERVERLESSIFY_IDLE_TIMEOUT_SECS="${SERVERLESSIFY_IDLE_TIMEOUT_SECS:-900}"
export SERVERLESSIFY_COLD_START_TIMEOUT_SECS=900
export SERVERLESSIFY_STATUS_INTERVAL_SECS=10
export SERVERLESSIFY_DAILY_STATE_FILE="${SERVERLESSIFY_DAILY_STATE_FILE:-$HOME/.config/serverlessify/qwen4-daily.json}"
export SERVERLESSIFY_DAILY_LIMIT_HOURS="${SERVERLESSIFY_DAILY_LIMIT_HOURS:-5}"
export SERVERLESSIFY_WAKE_ON_COMPLETIONS_ONLY=true
export SERVERLESSIFY_UPSTREAM_BEARER="$QWEN4_VLLM_API_KEY"
# Ordered chain: abliterated BF16 (circit-io). The stock FP8 east-empire URL 404s since
# 2026-12-09, so it is left out until that deployment is fixed.
# Comma-separated; proxy advances on transport/non-2xx. Shared bearer/model for every entry.
export SERVERLESSIFY_FALLBACK_URL="${SERVERLESSIFY_FALLBACK_URL:-https://circit-io--qwen4-abliterated-vllm-serve.us-east.modal.run}"
export SERVERLESSIFY_FALLBACK_MODEL="${SERVERLESSIFY_FALLBACK_MODEL:-qwen4-35b}"
export SERVERLESSIFY_FALLBACK_BEARER="${QWEN4_FALLBACK_BEARER:-}"
# Modal scales to zero 60 s after its last request and cold boots past the edge timeout.
# Keep a used fallback warm with /health pings for 15 min after its last client request.
export SERVERLESSIFY_FALLBACK_KEEPALIVE_SECS="${SERVERLESSIFY_FALLBACK_KEEPALIVE_SECS:-45}"
export SERVERLESSIFY_FALLBACK_KEEPALIVE_IDLE_SECS="${SERVERLESSIFY_FALLBACK_KEEPALIVE_IDLE_SECS:-900}"
unset QWEN4_VLLM_API_KEY
unset QWEN4_FALLBACK_BEARER

exec "$BIN" proxy

