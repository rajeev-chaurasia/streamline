#!/usr/bin/env bash
# Runs one stream through a mid-stream schema change and collects what each
# feature left behind: the producer switches to event version 2 halfway, the
# harness adds the column, and the stream restarts from a savepoint to pick
# it up. After the load a compaction rewrites the files, Spark replays the
# offsets, and the harness validates, measures pruning and reads the schema
# history, all against the compacted tables.
#
#   script/features_run.sh --name features --records 4800000 --rate 24000
#   script/features_run.sh --name features-smoke --records 1440000 --rate 24000 --smoke
#
# Every flag is parsed here and refused if unknown. With --smoke the files go
# to var/runs/ and never into evidence/.
set -euo pipefail
cd "$(dirname "$0")/.."
# A kubeconfig of its own: other projects on this machine switch the
# shared current context, which once sent an install to a local cluster.
export KUBECONFIG=$PWD/var/kubeconfig

NAME="" RECORDS="" RATE="" SMOKE=0
CHECKPOINT_MS=1000 WATERMARK_MS=30000 PARALLELISM=6 TASKMANAGERS=3 PARTITIONS=24 SEED=1
while [ $# -gt 0 ]; do
  flag=$1
  case "$flag" in
    --smoke) SMOKE=1; shift; continue ;;
    --name|--records|--rate) ;;
    *) echo "unknown argument: $flag" >&2; exit 2 ;;
  esac
  if [ $# -lt 2 ] || [[ $2 == --* ]]; then echo "$flag needs a value" >&2; exit 2; fi
  case "$flag" in
    --name) NAME=$2 ;;
    --records) RECORDS=$2 ;;
    --rate) RATE=$2 ;;
  esac
  shift 2
done
[ -n "$NAME" ] && [ -n "$RECORDS" ] && [ -n "$RATE" ] || { echo "--name, --records and --rate are required" >&2; exit 2; }
[[ $NAME =~ ^[a-z0-9-]+$ ]] || { echo "--name must be lowercase letters, digits and dashes" >&2; exit 2; }
# The Flink operator refuses deployment names over 45 characters, and the
# stream is named stream-NAME-STAMP with a 10-digit stamp.
[ ${#NAME} -le 27 ] || { echo "--name is ${#NAME} characters; at most 27 fit a Flink deployment name" >&2; exit 2; }
for v in RECORDS RATE; do
  [[ ${!v} =~ ^[0-9]+$ ]] || { echo "$v must be a whole number, got ${!v}" >&2; exit 2; }
done

if [ "$SMOKE" = 1 ]; then OUT=var/runs/$NAME; else OUT=evidence/$NAME; fi
[ ! -e "$OUT" ] || { echo "$OUT already exists; evidence is never overwritten" >&2; exit 2; }
STAMP=$(date +%s)
RUN=$NAME-$STAMP
TOPIC=$RUN
ICEBERG_NS=$(echo "${NAME}_$STAMP" | tr - _)
WORK=var/runs/$RUN
mkdir -p "$WORK"
# Sequence numbers count per partition, so this switches every partition to
# version 2 at the same point: half way through its share of the records.
V2_FROM=$((RECORDS / PARTITIONS / 2))
EVOLVE_AT_S=$((RECORDS / RATE / 2))
settings="name=$NAME records=$RECORDS rate=$RATE checkpoint_ms=$CHECKPOINT_MS watermark_ms=$WATERMARK_MS parallelism=$PARALLELISM taskmanagers=$TASKMANAGERS partitions=$PARTITIONS v2_from=$V2_FROM evolve_at_s=$EVOLVE_AT_S seed=$SEED smoke=$SMOKE run=$RUN namespace=$ICEBERG_NS"
echo "$settings" | tee "$WORK/settings.txt"

TF=(terraform -chdir=deploy/terraform)
REGISTRY=$("${TF[@]}" output -raw registry)
BUCKET=$("${TF[@]}" output -raw lake_bucket)
VERSION=${VERSION:-$(git rev-parse --short HEAD)}
K=(kubectl -n streamline)
H=(java -cp /opt/streamline/harness.jar streamline.harness.Main)

script/preflight.sh "$TOPIC" "$ICEBERG_NS"

# shellcheck source=script/run_lib.sh
source script/run_lib.sh
trap 'cleanup_failed_run "$WORK"' EXIT
setup_spark

echo "starting stream $RUN"
HA_TYPE=kubernetes
start_stream "$WORK"

drive=(java -cp /opt/streamline/load.jar streamline.load.Drive --bootstrap kafka-kafka-bootstrap:9092
  --topic "$TOPIC" --group "$RUN" --records "$RECORDS" --rate "$RATE" --partitions "$PARTITIONS"
  --seed "$SEED" --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS" --out /out
  --tripwire-lag off --v2-from "$V2_FROM")
start_pod "drive-$RUN" "$REGISTRY/tools:$VERSION" system 1500m 4Gi "${drive[@]}"
echo "driving $RECORDS records at $RATE/s, version 2 from sequence $V2_FROM"

# The column goes in while version 2 events are already arriving, as it
# would when producers upgrade first: until the restart they land with the
# column null, and after it with the column filled. The extra 20 s covers
# the drive pod's start, so the switch has happened before the column lands.
sleep $((EVOLVE_AT_S + 20))
start_pod "evolve-$RUN" "$REGISTRY/tools:$VERSION" system 500m 1Gi "${H[@]}" evolve \
  --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS"
collect_pod "evolve-$RUN" "$WORK/evolve" 300
echo "column added; restarting the stream from a savepoint"
"${K[@]}" patch flinkdeployment "stream-$RUN" --type merge -p '{"spec":{"restartNonce":1}}' >/dev/null
deadline=$((SECONDS + 600))
until "${K[@]}" get flinkdeployment "stream-$RUN" -o jsonpath='{.status.reconciliationStatus.lastStableSpec}' \
      | grep -q '"restartNonce":1' \
    && [ "$("${K[@]}" get flinkdeployment "stream-$RUN" -o jsonpath='{.status.jobStatus.state}')" = RUNNING ]; do
  [ "$SECONDS" -lt "$deadline" ] || { echo "stream-$RUN did not come back from its savepoint in 600 s" >&2; exit 1; }
  sleep 5
done
"${K[@]}" get flinkdeployment "stream-$RUN" -o json > "$WORK/restart.json"
echo "stream restarted with the new schema"

drive_deadline=$((SECONDS + RECORDS / RATE + 1800))
until pod_finished "drive-$RUN"; do
  [ "$SECONDS" -lt "$drive_deadline" ] || { echo "drive-$RUN is still running past its deadline" >&2; exit 1; }
  sleep 15
done
collect_pod "drive-$RUN" "$WORK/drive"
mkdir -p "$WORK/stream-logs"
for pod in $("${K[@]}" get pods -l "app=stream-$RUN" -o name); do
  "${K[@]}" logs "$pod" > "$WORK/stream-logs/${pod#pod/}.log" 2>&1 || true
done
"${K[@]}" delete flinkdeployment "stream-$RUN" >/dev/null

# With the stream stopped every file it wrote is in, so the counts before
# and after are the whole table's.
start_pod "compact-$RUN" "$REGISTRY/spark:$VERSION" compute 1 5Gi "${spark_submit[@]}" --class streamline.spark.Compact \
  /opt/streamline/streamline-spark.jar --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS" \
  --out /out/compaction.json
collect_pod "compact-$RUN" "$WORK/compact"

"${K[@]}" create configmap "offsets-$RUN" --from-file=offsets.csv="$WORK/drive/offsets.csv" >/dev/null
replay=("${spark_submit[@]}" --class streamline.spark.Replay /opt/streamline/streamline-spark.jar
  --bootstrap kafka-kafka-bootstrap:9092 --topic "$TOPIC" --offsets /etc/offsets/offsets.csv
  --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS" --report /out/replay.json)
start_pod "replay-$RUN" "$REGISTRY/spark:$VERSION" compute 1 5Gi "${replay[@]}"
collect_pod "replay-$RUN" "$WORK/replay"

harness=(sh -c "set -e
  H='java -cp /opt/streamline/harness.jar streamline.harness.Main'
  cp /etc/expected/* /out/
  \$H export --trino jdbc:trino://trino:8080/lake --namespace $ICEBERG_NS --out /out
  \$H pruning --trino jdbc:trino://trino:8080/lake --namespace $ICEBERG_NS --out /out/pruning.json
  \$H schema --lake /etc/streamline/lake.properties --trino jdbc:trino://trino:8080/lake --namespace $ICEBERG_NS --out /out/schema.json
  \$H validate --trino jdbc:trino://trino:8080/lake --namespace $ICEBERG_NS --expected /out --out /out/validation.json || true")
"${K[@]}" create configmap "expected-$RUN" --from-file="$WORK/drive/expected_aggs.csv" \
  --from-file="$WORK/drive/expected_partitions.csv" >/dev/null
start_pod "harness-$RUN" "$REGISTRY/tools:$VERSION" system 1 4Gi "${harness[@]}"
collect_pod "harness-$RUN" "$WORK/harness"

# Files gather in the run's own directory and move into place only once
# the run is complete, so a failed run never leaves a partial $OUT behind.
STAGE=$WORK/out
mkdir -p "$STAGE"
for f in offsets.csv producer_seconds.csv expected_aggs.csv expected_partitions.csv expected.json drive-args.txt; do
  cp "$WORK/drive/$f" "$STAGE/"
done
cp "$WORK/compact/compaction.json" "$WORK/replay/replay.json" "$STAGE/"
for f in stream_aggs.csv.gz batch_aggs.csv.gz sql_aggs.csv.gz tables.json snapshots.csv pruning.json schema.json validation.json; do
  cp "$WORK/harness/$f" "$STAGE/"
done
python3 - "$WORK/restart.json" "$STAGE/restart.json" <<'PY'
import json, sys
d = json.load(open(sys.argv[1]))
st = d["status"]
json.dump({"restart_nonce": d["spec"]["restartNonce"], "upgrade_mode": d["spec"]["job"]["upgradeMode"],
           "job_state": st["jobStatus"]["state"], "job_id": st["jobStatus"].get("jobId"),
           "upgrade_savepoint_path": st["jobStatus"].get("upgradeSavepointPath"),
           "savepoint_info": st["jobStatus"].get("savepointInfo")},
          open(sys.argv[2], "w"), indent=2, sort_keys=True)
PY
digests=()
for image in flink spark tools; do
  digests+=("$image=$(gcloud artifacts docker images describe "$REGISTRY/$image:$VERSION" --format='value(image_summary.digest)')")
done
python3 - "$STAGE/run.json" "$settings" "$(git rev-parse HEAD)" "${digests[@]}" <<'PY'
import json, sys
path, settings, commit, *digests = sys.argv[1:]
run = dict(kv.split("=", 1) for kv in settings.split())
run.update({"commit": commit, "image_digests": dict(d.split("=", 1) for d in digests)})
json.dump(run, open(path, "w"), indent=2, sort_keys=True)
PY
script/preflight.sh --after
mkdir -p "$(dirname "$OUT")"
mv "$STAGE" "$OUT"
python3 script/validate_evidence.py summarize "$OUT"
python3 - "$OUT/summary.json" <<'PY'
import json, sys
s = json.load(open(sys.argv[1]))
print(json.dumps({"divergent_windows": s.get("parity", {}).get("divergent_windows"), "features": s.get("features")},
                 indent=2))
PY
