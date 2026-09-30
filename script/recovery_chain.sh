#!/usr/bin/env bash
# Runs the recovery chain on GKE: for each planned fault, a fresh stream and
# topic, paced load, one injection, the Spark replay, then reconciliation and
# the raw files the validator recomputes from. A fault the system's own
# records do not show landing is recorded as missed and rerun with a new
# seeded time; it never counts.
#
#   script/recovery_chain.sh --name recovery --plan full
#   script/recovery_chain.sh --name recovery-smoke --plan smoke --smoke
#   script/recovery_chain.sh --name x --plan full --print-plan
#   script/recovery_chain.sh --name recovery --plan full --resume
#   script/recovery_chain.sh --name nc-recovery-tamper --plan one:flink-taskmanager-kill --tamper on
set -euo pipefail
cd "$(dirname "$0")/.."
# A kubeconfig of its own: other projects on this machine switch the
# shared current context, which once sent an install to a local cluster.
export KUBECONFIG=$PWD/var/kubeconfig

NAME="" PLAN="" SMOKE=0 PRINT=0 RESUME=0 SEED=7 RECONCILE=on FLINK_HA=on TAMPER=off
while [ $# -gt 0 ]; do
  flag=$1
  case "$flag" in
    --smoke) SMOKE=1; shift; continue ;;
    --print-plan) PRINT=1; shift; continue ;;
    --resume) RESUME=1; shift; continue ;;
    --name|--plan|--seed|--reconcile|--flink-ha|--tamper) ;;
    *) echo "unknown argument: $flag" >&2; exit 2 ;;
  esac
  if [ $# -lt 2 ] || [[ $2 == --* ]]; then echo "$flag needs a value" >&2; exit 2; fi
  case "$flag" in
    --name) NAME=$2 ;;
    --plan) PLAN=$2 ;;
    --seed) SEED=$2 ;;
    --reconcile) RECONCILE=$2 ;;
    --flink-ha) FLINK_HA=$2 ;;
    --tamper) TAMPER=$2 ;;
  esac
  shift 2
done
[[ $NAME =~ ^[a-z0-9-]+$ ]] || { echo "--name must be lowercase letters, digits and dashes" >&2; exit 2; }
# Streams are named stream-NAME-INDEX-TRY-STAMP, and the Flink operator
# refuses deployment names over 45 characters.
[ ${#NAME} -le 21 ] || { echo "--name is ${#NAME} characters; at most 21 fit a Flink deployment name" >&2; exit 2; }
[[ $PLAN =~ ^(full|smoke|one:[a-z-]+)$ ]] || { echo "--plan is full, smoke or one:KIND" >&2; exit 2; }
[[ $SEED =~ ^[0-9]+$ ]] || { echo "--seed must be a whole number" >&2; exit 2; }
[[ $RECONCILE =~ ^(on|off)$ && $FLINK_HA =~ ^(on|off)$ && $TAMPER =~ ^(on|off)$ ]] \
  || { echo "--reconcile, --flink-ha and --tamper are on or off" >&2; exit 2; }

# The full plan is 10 runs per category, interleaved in a seeded order so a
# drift in the cluster over the chain does not land on one category. The
# smoke plan runs every kind once, since the first run of any fault path is
# a smoke.
plan=$(python3 - "$PLAN" "$SEED" <<'PY'
import random, sys
plan, seed = sys.argv[1], int(sys.argv[2])
full = (["spark-executor-kill"] * 5 + ["flink-taskmanager-kill"] * 5
        + ["flink-jobmanager-kill"] * 4 + ["taskmanager-kill-in-checkpoint"] * 3 + ["checkpoint-storage-cutoff"] * 3
        + ["kafka-broker-kill"] * 4 + ["kafka-broker-isolation"] * 3 + ["kraft-controller-kill"] * 3)
if plan == "full":
    kinds = full
    random.Random(seed).shuffle(kinds)
elif plan == "smoke":
    kinds = sorted(set(full))
else:
    kind = plan.split(":", 1)[1]
    assert kind in full, f"unknown kind {kind}"
    kinds = [kind]
print("\n".join(kinds))
PY
)
echo "plan ($PLAN, seed $SEED):"
nl -v0 -w2 -s' ' <<<"$plan"
[ "$PRINT" = 0 ] || exit 0

if [ "$SMOKE" = 1 ]; then OUT=var/runs/$NAME; else OUT=evidence/$NAME; fi
header="name=$NAME plan=$PLAN seed=$SEED reconcile=$RECONCILE flink_ha=$FLINK_HA tamper=$TAMPER smoke=$SMOKE"
# A chain that stopped on something outside the system, such as the API
# connection dropping, carries on from its first unrecorded run with the same
# settings. Recorded runs are kept as they are, and the restart is noted.
if [ "$RESUME" = 1 ]; then
  [ "$(head -1 "$OUT/chain.txt" 2>/dev/null)" = "$header" ] || { echo "$OUT/chain.txt does not match these settings; nothing to resume" >&2; exit 2; }
  done_runs=$(find "$OUT/runs" -mindepth 1 -maxdepth 1 -type d | wc -l | tr -d ' ')
  echo "resumed_from=$done_runs" | tee -a "$OUT/chain.txt"
else
  [ ! -e "$OUT" ] || { echo "$OUT already exists; evidence is never overwritten" >&2; exit 2; }
  mkdir -p "$OUT/runs"
  echo "$header" | tee "$OUT/chain.txt"
fi

TF=(terraform -chdir=deploy/terraform)
REGISTRY=$("${TF[@]}" output -raw registry)
BUCKET=$("${TF[@]}" output -raw lake_bucket)
VERSION=${VERSION:-$(git rev-parse --short HEAD)}
K=(kubectl -n streamline)
RATE=24000 PARTITIONS=24 CHECKPOINT_MS=1000 WATERMARK_MS=30000 PARALLELISM=6 TASKMANAGERS=3
if [ "$FLINK_HA" = on ]; then HA_TYPE=kubernetes; else HA_TYPE=NONE; fi
RUN=setup
# shellcheck source=script/run_lib.sh
source script/run_lib.sh
trap 'cleanup_failed_run "var/runs/${RUN:-none}"' EXIT
setup_spark
trino=jdbc:trino://trino:8080/lake

# One planned fault, one attempt. Sets RESULT to landed or missed. Called
# directly, never inside $(...), where set -e would stop applying.
attempt() {
  local index=$1 kind=$2 try=$3
  local stamp; stamp=$(date +%s)
  RUN=$NAME-$index-$try-$stamp
  TOPIC=$RUN
  ICEBERG_NS=$(echo "${NAME}_${index}_${try}_$stamp" | tr - _)
  local work=var/runs/$RUN
  mkdir -p "$work"
  # Spark replays of 2.4M records can finish in under a minute, before a
  # seeded kill fires; executor kills get a replay long enough to hit.
  local records=2400000
  [ "$kind" != spark-executor-kill ] || records=12000000
  # A seeded delay into the load, different for every attempt of a run.
  # A replay's delay counts from its first running stage, and its tasks run
  # for about a minute, sometimes less, so it falls early in that minute.
  local low=20000 high=70000
  [ "$kind" != spark-executor-kill ] || { low=2000; high=15000; }
  local delay; delay=$(python3 -c "import random; print(random.Random($SEED * 1000 + $index * 10 + $try).randint($low, $high))")
  echo "run $index attempt $try: $kind, $records records, injection after ${delay} ms" | tee "$work/settings.txt"

  script/preflight.sh "$TOPIC" "$ICEBERG_NS" > "$work/preflight.txt"
  start_stream "$work"
  start_pod "drive-$RUN" "$REGISTRY/tools:$VERSION" system 1500m 4Gi java -cp /opt/streamline/load.jar streamline.load.Drive \
    --bootstrap kafka-kafka-bootstrap:9092 --topic "$TOPIC" --group "$RUN" --records "$records" --rate "$RATE" \
    --partitions "$PARTITIONS" --seed "$((SEED + index))" --lake /etc/streamline/lake.properties \
    --namespace "$ICEBERG_NS" --out /out --drain-timeout-s 900

  inject=(java -cp /opt/streamline/harness.jar streamline.harness.Main inject --kind "$kind" --run "$RUN"
    --topic "$TOPIC" --bootstrap kafka-kafka-bootstrap:9092 --flink-rest "http://stream-$RUN-rest:8081"
    --delay-ms "$delay" --out /out/injection.json)
  if [ "$kind" != spark-executor-kill ]; then
    start_pod "inject-$RUN" "$REGISTRY/tools:$VERSION" system 250m 512Mi "${inject[@]}"
  fi
  collect_pod "drive-$RUN" "$work/drive"
  "${K[@]}" create configmap "offsets-$RUN" --from-file=offsets.csv="$work/drive/offsets.csv" >/dev/null
  "${K[@]}" create configmap "expected-$RUN" --from-file="$work/drive/expected_aggs.csv" \
    --from-file="$work/drive/expected_partitions.csv" >/dev/null

  start_pod "replay-$RUN" "$REGISTRY/spark:$VERSION" compute 1 5Gi "${spark_submit[@]}" --class streamline.spark.Replay \
    /opt/streamline/streamline-spark.jar --bootstrap kafka-kafka-bootstrap:9092 --topic "$TOPIC" \
    --offsets /etc/offsets/offsets.csv --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS" --report /out/replay.json
  if [ "$kind" = spark-executor-kill ]; then
    local ip_deadline=$((SECONDS + 600))
    until ip=$("${K[@]}" get pod "replay-$RUN" -o jsonpath='{.status.podIP}') && [ -n "$ip" ]; do
      [ "$SECONDS" -lt "$ip_deadline" ] || { echo "replay-$RUN has no IP after 600 s" >&2; exit 1; }
      sleep 2
    done
    inject+=(--spark-ui "http://$ip:4040")
    start_pod "inject-$RUN" "$REGISTRY/tools:$VERSION" system 250m 512Mi "${inject[@]}"
  fi
  collect_pod "replay-$RUN" "$work/replay"
  local replay_done; replay_done=$(($(date +%s) * 1000))
  collect_pod "inject-$RUN" "$work/inject"
  "${K[@]}" delete flinkdeployment "stream-$RUN" >/dev/null

  local landed; landed=$(python3 -c "import json; print(json.load(open('$work/inject/injection.json'))['landed'])")
  if [ "$landed" != True ]; then
    record "$index" "$try" "$kind" "$work" "$replay_done" false
    RESULT=missed
    return
  fi

  # Reconcile on the Spark image, so the repair is a local Spark job and no
  # pod has to start another.
  local repair=(/opt/spark/bin/spark-submit --master 'local[4]' --driver-memory 12g --class streamline.spark.Repair
    /opt/streamline/streamline-spark.jar --bootstrap kafka-kafka-bootstrap:9092 --topic "$TOPIC"
    --offsets /etc/offsets/offsets.csv --lake /etc/streamline/lake.properties --namespace "$ICEBERG_NS"
    --out /out/repair-plan.json --report)
  local rounds=2
  [ "$RECONCILE" = on ] || rounds=0
  # The tamper control damages the tables after recovery, so validation has
  # known damage to report and reconciliation known damage to undo.
  local tamper=true
  [ "$TAMPER" = off ] || tamper="\$H tamper --trino $trino --namespace $ICEBERG_NS --expected /out --out /out/tamper.json"
  start_pod "reconcile-$RUN" "$REGISTRY/spark:$VERSION" compute 4 14Gi sh -c '
    set -e
    H="java -cp /opt/streamline/harness.jar streamline.harness.Main"
    cp /etc/expected/* /out/
    '"$tamper"'
    $H reconcile --trino '"$trino"' --namespace '"$ICEBERG_NS"' --expected /out --out-dir /out \
      --max-rounds '"$rounds"' -- "$@" || true
    $H export --trino '"$trino"' --namespace '"$ICEBERG_NS"' --out /out
    $H partitions --trino '"$trino"' --namespace '"$ICEBERG_NS"' --out /out/found_partitions.csv' reconcile "${repair[@]}"
  collect_pod "reconcile-$RUN" "$work/reconcile"
  record "$index" "$try" "$kind" "$work" "$replay_done" true
  RESULT=landed
}

# Appends the injection line and, for a counted run, its raw files.
record() {
  local index=$1 try=$2 kind=$3 work=$4 replay_done=$5 counted=$6
  local run; run=$(printf '%02d' "$index")
  python3 - "$work" "$run" "$try" "$kind" "$replay_done" "$OUT/injections.jsonl" <<'PY'
import json, sys
work, run, attempt, kind, replay_done, out = sys.argv[1:]
inj = json.load(open(f"{work}/inject/injection.json"))
line = {"run": run, "attempt": int(attempt), "category": inj["category"], "kind": kind,
        "target": inj.get("target"), "injected_at_ms": inj.get("injected_at_ms"),
        "fault_ended_at_ms": inj.get("fault_ended_at_ms"),
        # The replay finishing is recovery for a replay fault; the stream's
        # first checkpoint after the fault is recovery for everything else.
        "recovered_at_ms": int(replay_done) if kind == "spark-executor-kill" else inj.get("recovered_at_ms"),
        "landed": inj["landed"], "work_dir": work}
if not inj["landed"]:
    line["reason"] = "proof below threshold: " + json.dumps(inj["proof"], sort_keys=True)
with open(out, "a") as f:
    f.write(json.dumps(line, sort_keys=True) + "\n")
PY
  if [ "$counted" = true ]; then
    local dest=$OUT/runs/$run
    mkdir -p "$dest"
    python3 -c "import json; i=json.load(open('$work/inject/injection.json')); json.dump({'kind': i['kind'], 'proof': i['proof']}, open('$dest/landing.json', 'w'), indent=2, sort_keys=True)"
    cp "$work/drive/expected_aggs.csv" "$work/drive/expected_partitions.csv" "$work/drive/drive-args.txt" "$dest/"
    [ ! -f "$work/reconcile/tamper.json" ] || cp "$work/reconcile/tamper.json" "$dest/"
    cp "$work/reconcile/"{stream_aggs.csv.gz,batch_aggs.csv.gz,sql_aggs.csv.gz,found_partitions.csv,reconcile.json,pre_reconcile.json,tables.json} "$dest/"
  fi
}

index=0
while read -r kind; do
  if [ -d "$OUT/runs/$(printf '%02d' "$index")" ]; then index=$((index + 1)); continue; fi
  for try in 1 2 3; do
    attempt "$index" "$kind" "$try"
    [ "$RESULT" = missed ] || break
    [ "$try" -lt 3 ] || { echo "run $index ($kind) missed three times; stopping to find out why" >&2; exit 1; }
  done
  script/preflight.sh --after
  # Tripwire: a run that cannot be repaired early in the chain means
  # something is wrong with the system or the harness; stop and look.
  if [ "$RECONCILE" = on ] && [ "$index" -lt 3 ]; then
    clean=$(python3 -c "import json; print(json.load(open('$OUT/runs/$(printf '%02d' "$index")/reconcile.json'))['clean_after'])")
    [ "$clean" = True ] || { echo "run $index is still wrong after reconciliation; stopping the chain" >&2; exit 1; }
  fi
  index=$((index + 1))
done <<<"$plan"

python3 script/validate_evidence.py summarize "$OUT"
