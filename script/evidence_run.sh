#!/usr/bin/env bash
# Runs one load phase on GKE and collects its raw files: start a stream,
# drive paced load into it, replay the same offsets with Spark, then export,
# validate and extract visibility through the harness.
#
#   script/evidence_run.sh --name parity-load --records 18000000 --rate 24000
#   script/evidence_run.sh --name smoke-1 --records 1440000 --rate 24000 --smoke
#
# Every flag is parsed here and refused if unknown, and the parsed values are
# printed and recorded before anything starts. With --smoke the files go to
# var/runs/ and never into evidence/.
set -euo pipefail
cd "$(dirname "$0")/.."
# A kubeconfig of its own: other projects on this machine switch the
# shared current context, which once sent an install to a local cluster.
export KUBECONFIG=$PWD/var/kubeconfig

NAME="" RECORDS="" RATE="" SMOKE=0
CHECKPOINT_MS=2000 WATERMARK_MS=30000 PARALLELISM=6 TASKMANAGERS=3 PARTITIONS=24
SPARK_DEDUP=on TRIPWIRE_LAG=off COMPACT_EVERY_S=300 SEED=1
while [ $# -gt 0 ]; do
  flag=$1
  case "$flag" in
    --smoke) SMOKE=1; shift; continue ;;
    --name|--records|--rate|--checkpoint-ms|--watermark-ms|--parallelism|--taskmanagers|--partitions|--spark-dedup|--tripwire-lag|--compact-every-s|--seed) ;;
    *) echo "unknown argument: $flag" >&2; exit 2 ;;
  esac
  if [ $# -lt 2 ] || [[ $2 == --* ]]; then echo "$flag needs a value" >&2; exit 2; fi
  case "$flag" in
    --name) NAME=$2 ;;
    --records) RECORDS=$2 ;;
    --rate) RATE=$2 ;;
    --checkpoint-ms) CHECKPOINT_MS=$2 ;;
    --watermark-ms) WATERMARK_MS=$2 ;;
    --parallelism) PARALLELISM=$2 ;;
    --taskmanagers) TASKMANAGERS=$2 ;;
    --partitions) PARTITIONS=$2 ;;
    --spark-dedup) SPARK_DEDUP=$2 ;;
    --tripwire-lag) TRIPWIRE_LAG=$2 ;;
    --compact-every-s) COMPACT_EVERY_S=$2 ;;
    --seed) SEED=$2 ;;
  esac
  shift 2
done
[ -n "$NAME" ] && [ -n "$RECORDS" ] && [ -n "$RATE" ] || { echo "--name, --records and --rate are required" >&2; exit 2; }
[[ $NAME =~ ^[a-z0-9-]+$ ]] || { echo "--name must be lowercase letters, digits and dashes" >&2; exit 2; }
# The Flink operator refuses deployment names over 45 characters, and the
# stream is named stream-NAME-STAMP with a 10-digit stamp.
[ ${#NAME} -le 27 ] || { echo "--name is ${#NAME} characters; at most 27 fit a Flink deployment name" >&2; exit 2; }
for v in RECORDS RATE CHECKPOINT_MS WATERMARK_MS PARALLELISM TASKMANAGERS PARTITIONS COMPACT_EVERY_S SEED; do
  [[ ${!v} =~ ^[0-9]+$ ]] || { echo "$v must be a whole number, got ${!v}" >&2; exit 2; }
done
[[ $SPARK_DEDUP =~ ^(on|off)$ ]] || { echo "--spark-dedup is on or off" >&2; exit 2; }

if [ "$SMOKE" = 1 ]; then OUT=var/runs/$NAME; else OUT=evidence/$NAME; fi
[ ! -e "$OUT" ] || { echo "$OUT already exists; evidence is never overwritten" >&2; exit 2; }
STAMP=$(date +%s)
RUN=$NAME-$STAMP
TOPIC=$RUN
ICEBERG_NS=$(echo "${NAME}_$STAMP" | tr - _)
WORK=var/runs/$RUN
mkdir -p "$WORK"
settings="name=$NAME records=$RECORDS rate=$RATE checkpoint_ms=$CHECKPOINT_MS watermark_ms=$WATERMARK_MS parallelism=$PARALLELISM taskmanagers=$TASKMANAGERS partitions=$PARTITIONS spark_dedup=$SPARK_DEDUP tripwire_lag=$TRIPWIRE_LAG compact_every_s=$COMPACT_EVERY_S seed=$SEED smoke=$SMOKE run=$RUN namespace=$ICEBERG_NS"
echo "$settings" | tee "$WORK/settings.txt"

TF=(terraform -chdir=deploy/terraform)
REGISTRY=$("${TF[@]}" output -raw registry)
BUCKET=$("${TF[@]}" output -raw lake_bucket)
VERSION=${VERSION:-$(git rev-parse --short HEAD)}
K=(kubectl -n streamline)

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
  --tripwire-lag "$TRIPWIRE_LAG")
start_pod "drive-$RUN" "$REGISTRY/tools:$VERSION" system 1500m 4Gi "${drive[@]}"
echo "driving $RECORDS records at $RATE/s"

# Compaction runs beside the stream on a timer, as it would in service, one
# at a time: two rewrites of the same files reject each other's commit.
last_compaction=$(date +%s)
n=0
drive_deadline=$((SECONDS + RECORDS / RATE + 1800))
while ! pod_finished "drive-$RUN"; do
  [ "$SECONDS" -lt "$drive_deadline" ] || { echo "drive-$RUN is still running past its deadline" >&2; exit 1; }
  sleep 15
  if [ "$COMPACT_EVERY_S" -gt 0 ] && [ $(( $(date +%s) - last_compaction )) -ge "$COMPACT_EVERY_S" ] \
      && { [ "$n" = 0 ] || pod_finished "compact-$RUN-$n"; }; then
    n=$((n + 1))
    start_pod "compact-$RUN-$n" "$REGISTRY/spark:$VERSION" compute 1 5Gi "${spark_submit[@]}" --class streamline.spark.Compact \
      /opt/streamline/streamline-spark.jar --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS" --out /out/compaction.txt
    last_compaction=$(date +%s)
  fi
done
collect_pod "drive-$RUN" "$WORK/drive"
# Not seq: on macOS "seq 1 0" counts down and names a compaction that never ran.
for ((i = 1; i <= n; i++)); do collect_pod "compact-$RUN-$i" "$WORK/compact-$i"; done
# The JobManager logs every checkpoint's duration and the TaskManagers every
# Iceberg commit's, which is what tells a slow checkpoint from a slow commit.
mkdir -p "$WORK/stream-logs"
for pod in $("${K[@]}" get pods -l "app=stream-$RUN" -o name); do
  "${K[@]}" logs "$pod" > "$WORK/stream-logs/${pod#pod/}.log" 2>&1 || true
done
"${K[@]}" delete flinkdeployment "stream-$RUN" >/dev/null

"${K[@]}" create configmap "offsets-$RUN" --from-file=offsets.csv="$WORK/drive/offsets.csv" >/dev/null
replay=("${spark_submit[@]}" --class streamline.spark.Replay /opt/streamline/streamline-spark.jar
  --bootstrap kafka-kafka-bootstrap:9092 --topic "$TOPIC" --offsets /etc/offsets/offsets.csv
  --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS" --report /out/replay.json)
[ "$SPARK_DEDUP" = on ] || replay+=(--dedup off)
start_pod "replay-$RUN" "$REGISTRY/spark:$VERSION" compute 1 5Gi "${replay[@]}"
collect_pod "replay-$RUN" "$WORK/replay"

harness=(sh -c "set -e
  H='java -cp /opt/streamline/harness.jar streamline.harness.Main'
  cp /etc/expected/* /out/
  \$H export --trino jdbc:trino://trino:8080/lake --namespace $ICEBERG_NS --out /out
  \$H visibility --lake /etc/streamline/lake.properties --namespace $ICEBERG_NS --out /out
  \$H validate --trino jdbc:trino://trino:8080/lake --namespace $ICEBERG_NS --expected /out --out /out/validation.json || true")
"${K[@]}" create configmap "expected-$RUN" --from-file="$WORK/drive/expected_aggs.csv" \
  --from-file="$WORK/drive/expected_partitions.csv" >/dev/null
start_pod "harness-$RUN" "$REGISTRY/tools:$VERSION" system 1 4Gi "${harness[@]}"
collect_pod "harness-$RUN" "$WORK/harness"

# Files gather in the run's own directory and move into place only once
# the run is complete, so a failed run never leaves a partial $OUT behind.
STAGE=$WORK/out
mkdir -p "$STAGE"
for f in offsets.csv producer_seconds.csv lag.csv probe.csv expected_aggs.csv expected_partitions.csv expected.json drive-args.txt; do
  cp "$WORK/drive/$f" "$STAGE/"
done
cp "$WORK/replay/replay.json" "$STAGE/"
for f in stream_aggs.csv.gz batch_aggs.csv.gz sql_aggs.csv.gz tables.json snapshots.csv visibility.csv.gz validation.json; do
  cp "$WORK/harness/$f" "$STAGE/"
done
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
p, r, v = s.get("parity", {}), s.get("rate", {}), s.get("visibility", {})
print(f"replayed {s['records']['replayed']:,}; divergent windows {p.get('divergent_windows')}; "
      f"sustained {r.get('sustained')}; visibility p95 {v.get('p95_ms')} ms")
PY
