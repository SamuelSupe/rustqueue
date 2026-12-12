#!/usr/bin/env bash

start_acceptance_pod() {
  local pod=$1 image=$2 overrides=$3
  shift 3
  # A Ready Broker can still be unreachable from a newly created OrbStack Pod.
  # Retry only a read-only probe in the same network namespace, never the test.
  overrides=$(jq -c --arg image "$BROKER_IMAGE_B" \
    --arg url "http://$QUEUE-0.$QUEUE-brokers:4151/v1/health" '
    .apiVersion = "v1" |
    .spec.initContainers = [{
      name: "wait-for-broker", image: $image, imagePullPolicy: "Never",
      command: ["curl", "-fsS", "--connect-timeout", "2", "--max-time", "4",
                "--retry", "15", "--retry-delay", "1", "--retry-max-time", "30",
                "--retry-all-errors", $url]
    }]' <<<"$overrides")
  kubectl -n "$NAMESPACE" delete pod "$pod" --ignore-not-found >/dev/null
  kubectl -n "$NAMESPACE" run "$pod" --restart=Never --image="$image" \
    --image-pull-policy=Never --overrides="$overrides" "$@" >/dev/null
}

wait_pod_succeeded() {
  local pod=$1 deadline=$((SECONDS + ${2:-240})) phase
  while (( SECONDS < deadline )); do
    phase=$(kubectl -n "$NAMESPACE" get pod "$pod" -o jsonpath='{.status.phase}' 2>/dev/null || true)
    [[ "$phase" == "Succeeded" ]] && return 0
    [[ "$phase" == "Failed" ]] && return 1
    sleep 2
  done
  return 1
}
