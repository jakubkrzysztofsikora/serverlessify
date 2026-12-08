#!/usr/bin/env bash
set -u
cd "$(dirname "$0")"
rc=0

echo "== serverlessify CLI integration tests =="
echo
echo "-- Azure CLI integration --"
bash test_az.sh || rc=1

echo
echo "-- Scaleway (local scw) --"
bash test_scw.sh || rc=1

exit $rc
