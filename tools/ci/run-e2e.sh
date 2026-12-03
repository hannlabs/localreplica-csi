#!/usr/bin/env bash
set -euo pipefail
mode=${1:?single, recovery, failover or faults}
assets=$(realpath "${2:?asset directory}")
output=$(realpath -m "${3:?new output directory}")
binary=$(realpath target/release/localreplica-csi)
common=(--packages "$assets/packages" --binary "$binary" --output-dir "$output")
case "$mode" in
  single) python3 tools/k8s-e2e/run-vm.py "${common[@]}" --k3s "$assets/k3s" --images "$assets/images.tar" --mounted-restart --high-offset-check --pvc-size 3Gi ;;
  recovery) python3 tools/k8s-e2e/run-two-vm.py "${common[@]}" --k3s "$assets/k3s" --images "$assets/images.tar" --recovery ;;
  failover) python3 tools/k8s-e2e/run-two-vm.py "${common[@]}" --k3s "$assets/k3s" --images "$assets/images.tar" --automatic-failover ;;
  faults) python3 tools/vm-e2e/run-faults.py "${common[@]}" ;;
  *) echo 'Unknown E2E suite' >&2; exit 2 ;;
esac
python3 - "$output/report.json" <<'PY'
import json,sys
report=json.load(open(sys.argv[1]))
assert report['status']=='passed',report
assert report['checks'],report
print('Verified',len(report['checks']),'checks; binary:',report['binary_sha256'])
PY
