#!/usr/bin/env bash
# Starts test-infra's k3s and waits until it stays up: its node Ready, its containerd answering.
# k3s keeps its cluster state across starts, and exits once when the compose network gave it
# another address than last time ("NodeIPs changed"); the compose service doesn't restart it, so
# this does, up to three times. Sourced by up.sh and down.sh.
k3s_start() {
  local attempt _ id
  for attempt in 1 2 3; do
    k3s up -d k3s >/dev/null 2>&1
    for _ in $(seq 1 60); do
      id=$(k3s ps -aq k3s)
      [ "$(docker inspect -f '{{.State.Running}}' "$id")" = true ] || break
      if kubectl wait --for=condition=Ready node/k3s --timeout=2s >/dev/null 2>&1 &&
         k3s exec -T k3s ctr version >/dev/null 2>&1; then
        sleep 10 # still up a little later: not the start that exits on a new address
        if [ "$(docker inspect -f '{{.State.Running}}' "$id")" = true ] &&
           k3s exec -T k3s ctr version >/dev/null 2>&1; then
          echo "k3s is up"
          return 0
        fi
        break
      fi
      sleep 2
    done
    echo "k3s stopped (attempt $attempt): starting it again"
  done
  echo "k3s didn't stay up; its log: docker logs $(k3s ps -aq k3s)" >&2
  return 1
}
