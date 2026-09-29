# Shared by the evidence scripts. Expects K, REGISTRY, VERSION, BUCKET and RUN
# to be set by the caller.

# Starts a pod that runs one command, records its exit status, and waits to
# have its /out copied. Arguments go into the pod spec as a JSON list, so no
# shell ever splits them again.
#   start_pod NAME IMAGE POOL CPU MEMORY COMMAND...
# Without requests a run pod is the first to lose CPU and the first evicted
# on a busy node, so a slow load generator could fail a run on its own. No
# limits: a memory limit would also shrink the JVM's default heap. /out is
# an emptyDir because the Spark image runs as a user that cannot create it,
# and a pod that cannot record its exit status stops at once instead of
# sleeping as if it had.
start_pod() {
  local name=$1 image=$2 pool=$3 cpu=$4 memory=$5; shift 5
  [[ $cpu =~ ^[0-9]+m?$ && $memory =~ ^[0-9]+(Mi|Gi)$ ]] || { echo "start_pod $name: bad requests $cpu $memory" >&2; return 2; }
  local args
  # NUL-separated, since a script passed to sh -c spans several lines.
  args=$(printf '%s\0' "$@" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read().split("\0")[:-1]))')
  "${K[@]}" apply -f - >/dev/null <<YAML
apiVersion: v1
kind: Pod
metadata: {name: $name, namespace: streamline, labels: {app: streamline-run, run: $RUN}}
spec:
  serviceAccountName: streamline
  restartPolicy: Never
  nodeSelector: {streamline.dev/pool: $pool}
  tolerations: [{key: streamline.dev/pool, value: $pool, effect: NoSchedule}]
  containers:
    - name: main
      image: $image
      command: [/bin/sh, -c, 'touch /out/stdout.log || exit 1; "\$@" > /out/stdout.log 2>&1; echo \$? > /out/exit; sleep 7200', run]
      args: $args
      resources: {requests: {cpu: "$cpu", memory: $memory}}
      env:
        - name: POD_IP
          valueFrom: {fieldRef: {fieldPath: status.podIP}}
      volumeMounts:
        - {name: lake, mountPath: /etc/streamline}
        - {name: executor-template, mountPath: /etc/spark-templates}
        - {name: offsets, mountPath: /etc/offsets}
        - {name: expected, mountPath: /etc/expected}
        - {name: out, mountPath: /out}
  volumes:
    - {name: out, emptyDir: {}}
    - {name: lake, secret: {secretName: lake-properties}}
    - name: executor-template
      configMap: {name: spark-executor-template, optional: true}
    - name: offsets
      configMap: {name: offsets-$RUN, optional: true}
    - name: expected
      configMap: {name: expected-$RUN, optional: true}
YAML
}

# True once a pod's command has finished, false while it runs. A pod that
# died, or vanished, never writes its exit file, so that ends the script
# rather than leaving a wait that never returns.
pod_finished() {
  local name=$1 phase
  "${K[@]}" exec "$name" -- test -f /out/exit 2>/dev/null && return 0
  phase=$("${K[@]}" get pod "$name" -o jsonpath='{.status.phase}' 2>/dev/null || true)
  case "$phase" in
    Pending|Running) return 1 ;;
    *) echo "$name is ${phase:-gone}; its command never finished" >&2; exit 1 ;;
  esac
}

# Waits for a pod's command to finish, copies its /out, and deletes it.
#   collect_pod NAME DEST [TIMEOUT_S]
collect_pod() {
  local name=$1 dest=$2 timeout=${3:-10800}
  local deadline=$((SECONDS + timeout))
  until pod_finished "$name"; do
    [ "$SECONDS" -lt "$deadline" ] || { echo "$name did not finish within $timeout s" >&2; return 1; }
    sleep 10
  done
  mkdir -p "$dest"
  "${K[@]}" cp "$name:/out" "$dest" >/dev/null
  "${K[@]}" delete pod "$name" --wait=false >/dev/null
  [ "$(cat "$dest/exit")" = 0 ] || { echo "$name failed; see $dest/stdout.log" >&2; tail -20 "$dest/stdout.log" >&2; return 1; }
}

# Spark runs in client mode with the driver in a run pod, so the pod's exit
# status is the job's, and executors land on the compute pool.
# Two executors: the project's 48-CPU quota holds the compute pool at two
# nodes, and after the Trino workers they have room for two, not three. At
# 10g each the second never fit beside the driver, so they take 9g.
setup_spark() {
  spark_submit=(/opt/spark/bin/spark-submit --master k8s://https://kubernetes.default.svc --deploy-mode client
    --conf spark.kubernetes.namespace=streamline
    --conf "spark.kubernetes.container.image=$REGISTRY/spark:$VERSION"
    --conf spark.kubernetes.authenticate.executor.serviceAccountName=streamline
    --conf spark.kubernetes.executor.podTemplateFile=/etc/spark-templates/executor.yaml
    --conf spark.executor.instances=2 --conf spark.executor.cores=3 --conf spark.executor.memory=9g
    # A killed executor's task pool shuts down before the driver hears it is
    # gone, and every retry sent there in that gap is rejected at once: one
    # replay burned all four attempts of a task in 145 ms and aborted. A task
    # that fails on an executor is retried elsewhere instead.
    --conf spark.excludeOnFailure.enabled=true --conf spark.excludeOnFailure.task.maxTaskAttemptsPerExecutor=1
    --conf spark.driver.memory=4g --conf 'spark.driver.host=$(POD_IP)')
  "${K[@]}" create configmap spark-executor-template --dry-run=client -o yaml --from-literal=executor.yaml="
spec:
  nodeSelector: {streamline.dev/pool: compute}
  tolerations: [{key: streamline.dev/pool, value: compute, effect: NoSchedule}]
" | "${K[@]}" apply -f - >/dev/null
}

# Creates the run's topic, renders the FlinkDeployment, refusing any unset
# setting, and waits for the job to run. The topic comes first because the
# brokers never create one on demand and a source without it restarts
# forever; the wait is bounded for the same reason.
start_stream() {
  local work=$1 state deadline=$((SECONDS + 600))
  start_pod "topic-$RUN" "$REGISTRY/tools:$VERSION" system 250m 512Mi java -cp /opt/streamline/load.jar \
    streamline.load.Topic --bootstrap kafka-kafka-bootstrap:9092 --topic "$TOPIC" --partitions "$PARTITIONS" \
    --replication 3
  collect_pod "topic-$RUN" "$work/topic" 300
  export RUN REGISTRY VERSION LAKE_BUCKET=$BUCKET TOPIC NAMESPACE=$ICEBERG_NS CHECKPOINT_MS WATERMARK_MS PARALLELISM \
    TASKMANAGERS HA_TYPE
  python3 script/render.py < deploy/k8s/flinkdeployment.tmpl.yaml | tee "$work/flinkdeployment.yaml" | "${K[@]}" apply -f - >/dev/null
  until state=$("${K[@]}" get flinkdeployment "stream-$RUN" -o jsonpath='{.status.jobStatus.state}') \
      && [ "$state" = RUNNING ]; do
    [ "$SECONDS" -lt "$deadline" ] || { echo "stream-$RUN is ${state:-not started} after 600 s" >&2; return 1; }
    sleep 10
  done
}

# On a failed run, keeps each run pod's output and the stream's log, then
# removes the run's pods and stream, so a failure stops costing capacity.
cleanup_failed_run() {
  local status=$? work=$1 pod
  [ "$status" != 0 ] && [ -n "${RUN:-}" ] || return "$status"
  mkdir -p "$work/failed"
  for pod in $("${K[@]}" get pods -l "run=$RUN" -o name 2>/dev/null); do
    "${K[@]}" logs "$pod" > "$work/failed/${pod#pod/}.log" 2>&1 || true
    "${K[@]}" exec "${pod#pod/}" -- cat /out/stdout.log > "$work/failed/${pod#pod/}.stdout.log" 2>/dev/null || true
  done
  "${K[@]}" logs "deploy/stream-$RUN" > "$work/failed/stream-jobmanager.log" 2>&1 || true
  "${K[@]}" delete flinkdeployment "stream-$RUN" --ignore-not-found --wait=false >/dev/null || true
  "${K[@]}" delete pods -l "run=$RUN" --wait=false >/dev/null || true
  echo "run $RUN failed; its logs are in $work/failed and its pods and stream are deleted" >&2
  return "$status"
}
