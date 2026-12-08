#!/bin/bash
# An OS-level poweroff leaves the Scaleway server "stopped in place", which is still billed.
# Only the API poweroff action releases compute, so convert it.
set -u
CONF="$HOME/.config/serverlessify"
SCW=/opt/homebrew/bin/scw
res() { /usr/bin/python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))[sys.argv[2]])' "$CONF/qwen4-resources.json" "$1"; }
ID="$(res server_id)"
ZONE="$(res zone)"

state="$($SCW instance server get "$ID" zone="$ZONE" -o json 2>/dev/null | /usr/bin/python3 -c 'import json,sys; d=json.load(sys.stdin); print(d.get("state") or d["server"]["state"])')" || exit 0
if [ "$state" = "stopped in place" ]; then
  echo "$(date '+%F %T') server $ID is '$state'; issuing API poweroff"
  $SCW instance server stop "$ID" zone="$ZONE" -w >/dev/null 2>&1 && echo "$(date '+%F %T') now stopped"
fi
