#!/usr/bin/env bash
# Checks the cluster is fit to produce evidence before a run, and that
# monitoring survived it afterwards. Exits non-zero with the reason on the
# first failed check.
#   script/preflight.sh TOPIC NAMESPACE   before a run
#   script/preflight.sh --after           after a run
set -euo pipefail
cd "$(dirname "$0")/.."
# A kubeconfig of its own: other projects on this machine switch the
# shared current context, which once sent an install to a local cluster.
export KUBECONFIG=$PWD/var/kubeconfig
NS=streamline
STATE=var/preflight
mkdir -p "$STATE"

fail() { echo "preflight: $*" >&2; exit 1; }

monitoring() {
  local pod ready restarts
  pod=$(kubectl -n monitoring get pods -l app.kubernetes.io/name=prometheus -o jsonpath='{.items[0].metadata.name}')
  [ -n "$pod" ] || fail "no Prometheus pod"
  ready=$(kubectl -n monitoring get pod "$pod" -o jsonpath='{.status.containerStatuses[?(@.name=="prometheus")].ready}')
  [ "$ready" = true ] || fail "Prometheus is not ready"
  restarts=$(kubectl -n monitoring get pod "$pod" -o jsonpath='{.status.containerStatuses[?(@.name=="prometheus")].restartCount}')
  # A restart since the last check means monitoring fell over during a run.
  if [ -f "$STATE/prometheus-restarts" ] && [ "$restarts" != "$(cat "$STATE/prometheus-restarts")" ]; then
    fail "Prometheus restarted since the last check ($(cat "$STATE/prometheus-restarts") -> $restarts)"
  fi
  echo "$restarts" > "$STATE/prometheus-restarts"
  echo "ok: Prometheus ready, $restarts restarts"
}

if [ "${1:-}" = --after ]; then
  [ $# -eq 1 ] || fail "--after takes no other arguments"
  monitoring
  exit 0
fi
[ $# -eq 2 ] || fail "usage: preflight.sh TOPIC NAMESPACE | --after"
TOPIC=$1
ICEBERG_NS=$2

context=$(kubectl config current-context)
case "$context" in *_streamline) ;; *) fail "kubectl context is $context, not the streamline cluster" ;; esac

for ns in "$NS" monitoring strimzi flink-operator cnpg-system; do
  while read -r kind name want have; do
    [ "${have:-0}" = "$want" ] || fail "$ns $kind/$name has ${have:-0} of $want ready"
  done < <(kubectl -n "$ns" get deploy,statefulset -o jsonpath='{range .items[*]}{.kind} {.metadata.name} {.spec.replicas} {.status.readyReplicas}{"\n"}{end}')
done
echo "ok: every deployment and statefulset fully available"

brokers=$(kubectl -n "$NS" get pods -l strimzi.io/pool-name=dual -o jsonpath='{range .items[*]}{.status.containerStatuses[0].ready}{"\n"}{end}' | grep -c true || true)
[ "$brokers" = 3 ] || fail "$brokers of 3 Kafka brokers ready"
topics=(kubectl -n "$NS" exec kafka-dual-0 -c kafka -- /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092)
urp=$("${topics[@]}" --describe --under-replicated-partitions)
[ -z "$urp" ] || fail "under-replicated partitions: $urp"
if "${topics[@]}" --list | grep -qx "$TOPIC"; then fail "topic $TOPIC already exists"; fi
echo "ok: 3 brokers, no under-replicated partitions, topic $TOPIC is new"

kubectl -n "$NS" get cluster.postgresql.cnpg.io lake -o jsonpath='{.status.phase}' | grep -q 'healthy' \
  || fail "the catalog's Postgres is not healthy"

trino=(kubectl -n "$NS" exec deploy/trino-coordinator -- trino --output-format TSV --execute)
workers=$("${trino[@]}" "SELECT count(*) FROM system.runtime.nodes WHERE NOT coordinator AND state = 'active'")
[ "$workers" = 2 ] || fail "$workers of 2 Trino workers active"
schema=$("${trino[@]}" "SHOW SCHEMAS FROM lake LIKE '$ICEBERG_NS'")
[ -z "$schema" ] || fail "Iceberg namespace $ICEBERG_NS already exists"
echo "ok: catalog healthy, 2 Trino workers, namespace $ICEBERG_NS is new"

preempted=$(kubectl get events -A --field-selector reason=PreemptScheduled -o name 2>/dev/null | wc -l | tr -d ' ')
recent=$(kubectl get events -A -o jsonpath='{range .items[*]}{.reason} {.lastTimestamp}{"\n"}{end}' \
  | awk -v since="$(date -u -v-10M +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '10 minutes ago' +%Y-%m-%dT%H:%M:%SZ)" \
      'tolower($1) ~ /preempt/ && $2 >= since' | wc -l | tr -d ' ')
[ "$recent" = 0 ] || fail "$recent node preemption events in the last 10 minutes"
echo "ok: no preemptions in the last 10 minutes ($preempted preemption events on record)"

monitoring
