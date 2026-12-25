#!/usr/bin/env bash
# Destroys the manual-test setup (README.md): deletes the namespace da-manual, and with it every
# server's data, the lakes and the cluster's state, then stops test-infra's k3s (started first if
# it was stopped, since only a running k3s can delete). The images stay in k3s, so the next up.sh
# starts quickly.
#   test-infra/manual/down.sh              delete the namespace, stop k3s
#   test-infra/manual/down.sh --keep-k3s   delete the namespace, leave k3s running
set -euo pipefail
here="$(cd "$(dirname "$0")" && pwd)"
infra="$(dirname "$here")"
export KUBECONFIG="$infra/.k3s/kubeconfig.yaml"
k3s() { docker compose -f "$infra/compose.yaml" --profile k3s "$@"; }

. "$here/k3s-start.sh"
k3s_start
kubectl delete namespace da-manual --ignore-not-found --wait=true --timeout=5m
# k3s's local-path provisioner deletes a volume's directory with a helper pod. Under disk pressure
# (the lakes are what fills the disk) that pod can't be scheduled, and the directory stays: once
# 50 GB. So: give the provisioner a minute, then delete the setup's volumes and directories left.
pvs() { kubectl get pv -o jsonpath='{range .items[?(@.spec.claimRef.namespace=="da-manual")]}{.metadata.name}{"\n"}{end}'; }
for _ in $(seq 1 30); do [ -z "$(pvs)" ] && break; sleep 2; done
left=$(pvs)
[ -z "$left" ] || kubectl delete pv $left --wait=false >/dev/null
k3s exec -T k3s sh -c 'rm -rf /var/lib/rancher/k3s/storage/*_da-manual_*'
if [ "${1:-}" != --keep-k3s ]; then
  k3s stop k3s
fi
echo "The manual-test setup is gone. The test suites' containers, if up.sh stopped them: test-infra/up.sh"
