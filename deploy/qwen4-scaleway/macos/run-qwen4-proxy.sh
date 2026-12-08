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
export SERVERLESSIFY_WAKE_ON_COMPLETIONS_ONLY=true
export SERVERLESSIFY_UPSTREAM_BEARER="$QWEN4_VLLM_API_KEY"
export SERVERLESSIFY_FALLBACK_URL="${SERVERLESSIFY_FALLBACK_URL:-https://east-empire-company--qwen4-modal-vllm-serve.us-east.modal.run}"
export SERVERLESSIFY_FALLBACK_MODEL="${SERVERLESSIFY_FALLBACK_MODEL:-qwen4-35b}"
export SERVERLESSIFY_FALLBACK_BEARER="${QWEN4_FALLBACK_BEARER:-}"
unset QWEN4_VLLM_API_KEY
unset QWEN4_FALLBACK_BEARER

exec "$BIN" proxy
