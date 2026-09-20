# 0003 Exactly once into Iceberg rides on checkpoints

## Decision

The stream's Iceberg sinks commit only when a Flink checkpoint completes, and
the Kafka source's offsets are stored in the same checkpoint. After a failure
the job restores the last completed checkpoint: the offsets rewind to match
the last commit, and files written after it are never committed. The Kafka
source also commits its offsets to the consumer group at that moment, which
is what the load driver's lag samples read.

The replay writes each table in one Iceberg commit that replaces its contents,
so a retried executor task or a rerun of the whole job never doubles a row.

## How it is checked

- `StreamJobTest` kills TaskManagers right after commits, so the kills fall
  between one checkpoint's commit and the next, and asserts from the execution
  graph that the tasks really restarted. The tables must then match the
  generator's expectation exactly.
- `ReplayTest` fails one task in the read stage and one in the write stage,
  confirms both failures through a Spark listener, and requires an exact
  table.

## Costs

Visibility is bounded below by the checkpoint interval: nothing is readable in
Iceberg until the checkpoint that wrote it completes. A short interval means
many small files, which is why compaction runs beside the stream.
