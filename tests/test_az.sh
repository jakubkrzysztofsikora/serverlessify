#!/usr/bin/env bash
set -u
cd "$(dirname "$0")" && source ./lib.sh
require jq; require ssh

AZ_HOST=${SERVERLESSIFY_AZ_HOST:?set SERVERLESSIFY_AZ_HOST to an SSH host with Azure CLI access}
API_VERSION=2024-03-01

az_run() {
  local remote_cmd
  printf -v remote_cmd '%q ' az "$@"
  ssh -o BatchMode=yes -o ConnectTimeout=15 "$AZ_HOST" "$remote_cmd"
}

T=az_auth_preflight
out=$(az_run account show -o json 2>/dev/null)
if [ $? -ne 0 ]; then
  fail "$T" "az account show failed on configured host"
  summary; exit 1
fi
SUB=$(jq -r '.id // empty' <<<"$out")
STATE=$(jq -r '.state // empty' <<<"$out")
assert_eq "$T" "Enabled" "$STATE"
note "Azure account available; subscription state=$STATE"
[ -n "$SUB" ] || { fail "$T" "no subscription id"; summary; exit 1; }

reg=$(az_run provider show -n Microsoft.Compute --query registrationState -o tsv 2>/dev/null)
assert_eq az_compute_provider_registered "Registered" "$reg"

vms=$(az_run vm list -d -o json 2>/dev/null)
if printf '%s' "$vms" | valid_json_array; then
  N=$(jq 'length' <<<"$vms")
  pass az_vm_inventory
  note "$N VMs discovered"
else
  fail az_vm_inventory "not a JSON array"
  vms=""
fi

RG=${SERVERLESSIFY_AZ_RG:-}
VM=${SERVERLESSIFY_AZ_VM:-}
if { [ -n "$RG" ] && [ -z "$VM" ]; } || { [ -z "$RG" ] && [ -n "$VM" ]; }; then
  fail az_target_config "set both SERVERLESSIFY_AZ_VM and SERVERLESSIFY_AZ_RG"
  summary; exit 1
fi
if [ -z "$RG" ] && [ -z "$VM" ] && [ -n "$vms" ]; then
  sel=$(jq -r '([.[] | select(.powerState == "VM running")][0])
                 // (.[0] // empty)
                 | if . == null then "" else "\(.resourceGroup) \(.name)" end' <<<"$vms")
  RG=${sel%% *}
  VM=${sel#* }
  [ -n "$VM" ] && note "auto-selected a VM for read-only state checks; set SERVERLESSIFY_AZ_VM + SERVERLESSIFY_AZ_RG to pin"
fi

if [ -n "$VM" ]; then
  url="https://management.azure.com/subscriptions/$SUB/resourceGroups/$RG/providers/Microsoft.Compute/virtualMachines/$VM/instanceView?api-version=$API_VERSION"
  rest=$(az_run rest --method GET --url "$url" 2>&1)
  if [ $? -ne 0 ]; then
    fail az_instance_view_rest "az rest failed"
  else
    first=$(jq -r '[.statuses[]? | select(.code | startswith("PowerState/")) | .code][0] // empty' <<<"$rest")
    if [ -z "$first" ]; then
      fail az_instance_view_state_contract "instanceView response has no PowerState status"
    else
      assert_in az_instance_view_state_contract "$first" \
        "PowerState/running|PowerState/starting|PowerState/stopping|PowerState/deallocating|PowerState/deallocated|PowerState/stopped"
      note "VM power state=$first (API version=$API_VERSION)"
    fi
  fi

  ps=$(az_run vm show -g "$RG" -n "$VM" --query provisioningState -o tsv 2>/dev/null)
  assert_in az_vm_provisioning_state "$ps" "Succeeded|Updating"
else
  skip az_instance_view_state_contract "no VM in subscription; set SERVERLESSIFY_AZ_VM + SERVERLESSIFY_AZ_RG"
  skip az_vm_provisioning_state "no VM in subscription"
fi


summary
