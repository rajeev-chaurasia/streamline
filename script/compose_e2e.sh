#!/usr/bin/env bash
# Runs the pipeline end to end on the local compose stack: fill a topic,
# stream it with Flink, replay it with Spark, and compare both through Trino.
# Stops the stack on exit, success or not.
set -euo pipefail
cd "$(dirname "$0")/.."
RECORDS=${RECORDS:-40000}
NS=e2e
COMPOSE=(docker compose -f deploy/compose/compose.yaml)

free_gb=$(df -g /System/Volumes/Data 2>/dev/null | awk 'NR==2 {print $4}' || df -BG / | awk 'NR==2 {gsub("G","",$4); print $4}')
if [ "${free_gb:-0}" -lt 15 ]; then
  echo "only ${free_gb} GB free; refusing to start the stack below 15 GB" >&2
  exit 1
fi

[ -f streamline-flink/target/streamline-flink-0.1.0-job.jar ] || mvn -q package -DskipTests
rm -rf var/compose && mkdir -p var/compose
trap '"${COMPOSE[@]}" --profile tools down --remove-orphans >/dev/null 2>&1 || true' EXIT
"${COMPOSE[@]}" up -d --wait kafka postgres seaweedfs trino jobmanager taskmanager

# Anonymous S3 is enough for a throwaway local store; this makes the bucket.
"${COMPOSE[@]}" exec -T seaweedfs sh -c 'echo "s3.bucket.create -name lake" | weed shell' >/dev/null

fill=(--bootstrap kafka:9092 --topic events --records "$RECORDS" --partitions 4 --out /out)
"${COMPOSE[@]}" run --rm loader java -cp /jobs/streamline-load-0.1.0-job.jar streamline.load.Fill "${fill[@]}"

stream=(--bootstrap kafka:9092 --topic events --lake /etc/streamline/lake.properties --namespace "$NS"
  --checkpoint-dir s3://lake/checkpoints/"$NS" --checkpoint-ms 1000 --bounded true --parallelism 1)
"${COMPOSE[@]}" exec -T jobmanager flink run -c streamline.flink.StreamJob /jobs/streamline-flink-0.1.0-job.jar "${stream[@]}"

replay=(--bootstrap kafka:9092 --topic events --offsets /out/offsets.csv --lake /etc/streamline/lake.properties
  --namespace "$NS" --report /out/replay.json)
"${COMPOSE[@]}" run --rm spark /opt/spark/bin/spark-submit --master 'local[2]' --driver-memory 1g \
  --class streamline.spark.Replay /jobs/streamline-spark-0.1.0-job.jar "${replay[@]}"

trino() { "${COMPOSE[@]}" exec -T trino trino --output-format TSV --execute "$1"; }
windows=$(trino "SELECT count(*) FROM lake.$NS.agg_stream")
diff=$(trino "SELECT count(*) FROM ((SELECT * FROM lake.$NS.agg_stream EXCEPT SELECT * FROM lake.$NS.agg_batch)
  UNION ALL (SELECT * FROM lake.$NS.agg_batch EXCEPT SELECT * FROM lake.$NS.agg_stream))")
expected=$(($(wc -l < var/compose/expected_aggs.csv) - 1))
echo "windows: stream $windows, expected $expected; rows that differ between stream and replay: $diff"
[ "$windows" = "$expected" ] && [ "$diff" = 0 ]
