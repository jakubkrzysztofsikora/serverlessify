#!/usr/bin/env bash
set -u
cd "$(dirname "$0")" && source ./lib.sh
require jq; require scw

projs=$(scw account project list -o json 2>/dev/null)
if printf '%s' "$projs" | valid_json_array; then
  N=$(jq 'length' <<<"$projs")
  if [ "$N" -ge 1 ]; then
    pass scw_auth_preflight
    note "$N projects"
  else
    fail scw_auth_preflight "0 projects returned"
  fi
else
  fail scw_auth_preflight "project list did not return a JSON array"
  summary; exit 1
fi

srv=$(scw instance server list -o json 2>/dev/null)
if printf '%s' "$srv" | valid_json_array; then
  N=$(jq 'length' <<<"$srv")
  pass scw_server_inventory
  note "$N servers discovered"
else
  fail scw_server_inventory "not a JSON array"
  srv=""
fi

TARGET=${SERVERLESSIFY_SCW_SERVER_ID:-$(jq -r '.[0].id // empty' <<<"$srv" 2>/dev/null)}
ZONE=${SERVERLESSIFY_SCW_ZONE:-$(jq -r --arg id "$TARGET" '.[] | select(.id == $id) | .zone' <<<"$srv" 2>/dev/null | head -1)}
if [ -n "$TARGET" ]; then
  note "checking a server with the configured or default selection"
  st=$(scw instance server get "$TARGET" zone="$ZONE" -o json 2>/dev/null | jq -r '.state // empty')
  assert_in scw_server_state_contract "$st" "running|starting|stopping|stopped|stopped in place|locked"
  note "server state='$st' (read-only CLI response)"
else
  skip scw_server_state_contract "no servers; set SERVERLESSIFY_SCW_SERVER_ID + SERVERLESSIFY_SCW_ZONE"
fi



summary
