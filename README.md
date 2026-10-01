# Streamline

A unified batch and streaming data runtime. One Java processing layer is
compiled into a Flink streaming job and a Spark batch job. Both read the same
Kafka topic and write Iceberg tables that Trino queries, and every run is
checked by recomputing the same aggregates three ways: from the stream, from
the batch replay, and in SQL from the raw events.

```mermaid
flowchart TD
    gen["Load driver<br/>paced, seeded events"]:::load --> kafka[("Kafka<br/>KRaft, 3 brokers")]:::kafka

    subgraph shared ["streamline-core: one rule set"]
        rules["event-time windows<br/>lateness rule<br/>dedup by event id"]:::core
    end

    kafka --> flink["Flink stream<br/>watermarks, RocksDB state,<br/>checkpoints to object storage"]:::flink
    kafka --> spark["Spark replay<br/>same offsets, same rules"]:::spark
    rules -. compiled into .-> flink
    rules -. compiled into .-> spark

    flink --> iceberg[("Iceberg tables<br/>events, events_late,<br/>agg_stream, agg_batch")]:::lake
    spark --> iceberg
    compact["Spark compaction"]:::spark --> iceberg
    iceberg --> trino["Trino<br/>validation and reconciliation"]:::trino

    classDef load fill:#fde68a,stroke:#b45309,color:#1f2937
    classDef kafka fill:#fecaca,stroke:#b91c1c,color:#1f2937
    classDef core fill:#ddd6fe,stroke:#6d28d9,color:#1f2937
    classDef flink fill:#bfdbfe,stroke:#1d4ed8,color:#1f2937
    classDef spark fill:#fed7aa,stroke:#c2410c,color:#1f2937
    classDef lake fill:#bbf7d0,stroke:#15803d,color:#1f2937
    classDef trino fill:#fbcfe8,stroke:#be185d,color:#1f2937
    style shared fill:#f5f3ff,stroke:#6d28d9
```

## What it does

- **One processing layer, two engines.** `streamline-core` holds the event
  codec, the lateness rule, the one-minute window and the aggregate. The
  Flink job and the Spark job call the same classes, and a Maven enforcer
  rule keeps the core module on the JDK alone, with no engine on its
  classpath.
- **Event time with watermarks.** Watermarks are generated per Kafka
  partition and fire windows. Whether an event counts is decided by a rule on
  the record itself, so the stream and the replay make the same call; the
  count of events the watermark dropped is checked to be zero in every run
  ([0001](docs/adr/0001-lateness-is-a-rule-on-the-record.md)).
- **Exactly once into Iceberg.** The Flink sinks commit on checkpoints with
  RocksDB incremental state in object storage, and Kubernetes HA restores a
  killed JobManager from the last completed checkpoint
  ([0003](docs/adr/0003-exactly-once-rides-on-checkpoints.md)).
- **Duplicates.** Producers resend, and the stream drops repeated event ids
  within a stated horizon while the replay deduplicates over its whole range
  ([0002](docs/adr/0002-duplicates-are-dropped-within-a-horizon.md)).
- **Schema evolution.** Producers move to event version 2, which adds an
  optional column; the column is added to the table, and the stream restarts
  from a savepoint with the new schema without losing a record.
- **Compaction and pruning.** Spark rewrites the stream's small files beside
  the running stream. Tables are partitioned by event hour and a bucket of the
  source id, so a filtered query reads only the matching files.
- **Validation and reconciliation.** Trino compares every window across the
  stream table, the replay table and a SQL recomputation from raw events, and
  checks every expected partition is present. Reconciliation rewrites whole
  hours from Kafka and validates again
  ([0005](docs/adr/0005-reconciliation-rewrites-whole-hours.md)).

## Results

Every number below is rendered from `evidence/*/summary.json`, and each
summary is recomputed from the raw files beside it by
`script/validate_evidence.py`, which CI runs along with a SHA-256 manifest
check. Runs were on GKE: three Kafka brokers, three Flink TaskManagers of 2.4
vCPU with two slots each (parallelism 6), Spark on two executors, Iceberg
on Cloud Storage with a JDBC catalog, and a 24-partition topic per run. Rows
starting `nc-` are controls with one mechanism switched off or starved, run
to show the checks fail when they should.

<!-- results:start -->
| Phase | Result |
|---|---|
| `features` | a filter on one hour and one source read 604,021 of 4,747,803 rows in 6 of 13 splits; compaction took events from 512 files to 8; schema evolved mid-stream: 2,397,657 version 1 rows and 2,350,146 version 2 rows, 1,656,604 of them written with the new column, 50 commits under the old schema and 16 under the new; 0 divergent windows after all of it |
| `nc-parity-nodedup` | 2,400,000 Kafka records replayed; 188 windows compared across batch, expected, sql, stream: **131 divergent**; late events batch 2,339, expected 2,319, stream 2,319; 0 dropped by the watermark; offered 24,000 events/s median (min 23,952) over 101 s; lag peaked at 229,978 records against a bound of 120,000, **not sustained**; event-to-Iceberg visibility over 2,373,927 rows: p50 3.58 s, **p95 7.36 s**, p99 10.04 s; probe saw 101 of 101 markers, p95 7.52 s |
| `nc-parity-short-watermark` | 2,400,000 Kafka records replayed; 191 windows compared across batch, expected, sql, stream: **64 divergent**; late events batch 2,319, expected 2,319, stream 2,319; 122,780 dropped by the watermark; offered 24,000 events/s median (min 23,976) over 101 s; lag peaked at 274,075 records against a bound of 120,000, **not sustained**; event-to-Iceberg visibility over 2,373,927 rows: p50 3.48 s, **p95 7.85 s**, p99 11.07 s; probe saw 101 of 101 markers, p95 8.03 s |
| `nc-recovery-tamper` | control: 1 flink-taskmanager-kill run, reconciliation on, Flink HA on; tampered: validation reported 192 of 192 divergent windows and 1 of 1 missing partitions; **0 divergent windows, 0 missing partitions** left |
| `nc-recovery-unsafe` | control: 1 flink-jobmanager-kill run, reconciliation off, Flink HA off; 128 divergent windows and 0 missing partitions found; **128 divergent windows, 0 missing partitions** left |
| `nc-slow-checkpoint` | 2,400,000 Kafka records replayed; 191 windows compared across batch, expected, sql, stream: **0 divergent**; late events batch 2,319, expected 2,319, stream 2,319; 0 dropped by the watermark; offered 24,000 events/s median (min 24,000) over 101 s; lag peaked at 773,891 records against a bound of 120,000, **not sustained**; event-to-Iceberg visibility over 2,373,927 rows: p50 16.91 s, **p95 31.59 s**, p99 32.62 s; probe saw 101 of 101 markers, p95 31.97 s |
| `nc-throughput-starved` | 2,400,000 Kafka records replayed; 192 windows compared across batch, expected, sql, stream: **0 divergent**; late events batch 2,319, expected 2,319, stream 2,319; 0 dropped by the watermark; offered 24,000 events/s median (min 23,989) over 101 s; lag peaked at 617,229 records against a bound of 120,000, **not sustained**; event-to-Iceberg visibility over 2,373,927 rows: p50 6.54 s, **p95 23.95 s**, p99 25.95 s; probe saw 101 of 101 markers, p95 24.04 s |
| `parity-load` | 18,000,000 Kafka records replayed; 896 windows compared across batch, expected, sql, stream: **0 divergent**; late events batch 17,683, expected 17,683, stream 17,683; 0 dropped by the watermark; offered 24,000 events/s median (min 23,952) over 751 s; lag peaked at 299,186 records against a bound of 120,000, **not sustained**; event-to-Iceberg visibility over 17,804,014 rows: p50 3.96 s, **p95 8.32 s**, p99 11.26 s; probe saw 751 of 751 markers, p95 8.66 s |
| `recovery` | **30 recovery runs** with a fault confirmed landed (executor 10, checkpoint 10, kafka 10); 2 injections missed live work and were rerun; after reconciliation **0 missing partitions, 0 divergent windows**; 0 runs needed a repair (0 divergent windows and 0 missing partitions before it) |

Rendered by `python3 script/readme_numbers.py` from `evidence/*/summary.json`; CI fails if this table and the evidence disagree.
<!-- results:end -->

## Recovery testing

Each recovery run gets its own topic, stream and tables, paced load, and one
fault at a seeded time. A fault counts only when the system's own records
show it landed on live work: a failed Spark task, a Flink restart from a
checkpoint, a partition leader moving. An injection that missed is recorded
and rerun, never counted
([0006](docs/adr/0006-a-fault-counts-only-when-it-landed.md)).

```mermaid
flowchart TD
    start["fresh topic, stream and tables"]:::step --> load["paced load"]:::step
    load --> fault{"one fault at a seeded time"}:::fault
    fault --> exec["executor<br/>Spark executor or<br/>Flink TaskManager killed"]:::fault
    fault --> ckpt["checkpoint<br/>JobManager killed, TaskManager killed<br/>mid-checkpoint, storage cut off"]:::fault
    fault --> kfk["Kafka<br/>broker killed or isolated,<br/>KRaft controller killed"]:::fault
    exec --> proof{"landed?<br/>proof from Flink, Spark<br/>and Kafka metadata"}:::check
    ckpt --> proof
    kfk --> proof
    proof -- no --> rerun["recorded as missed,<br/>rerun at a new time"]:::miss
    proof -- yes --> replay["Spark replay of the same offsets"]:::step
    replay --> validate["Trino validation"]:::check
    validate --> reconcile["reconciliation if needed,<br/>then validation again"]:::check

    classDef step fill:#bfdbfe,stroke:#1d4ed8,color:#1f2937
    classDef fault fill:#fecaca,stroke:#b91c1c,color:#1f2937
    classDef check fill:#bbf7d0,stroke:#15803d,color:#1f2937
    classDef miss fill:#e5e7eb,stroke:#4b5563,color:#1f2937
```

## Layout

| Module | Role |
|---|---|
| `streamline-core` | Event codec, lateness rule, windows, aggregates; no engine code |
| `streamline-lake` | Iceberg schemas, partition specs and catalog access |
| `streamline-flink` | The streaming job |
| `streamline-spark` | Batch replay, compaction and the reconciliation repair |
| `streamline-load` | Paced, seeded load driver that also writes the expected results |
| `streamline-harness` | Validation, reconciliation, fault injection, visibility, pruning |
| `streamline-it` | End-to-end tests on containers |
| `deploy/` | Terraform for GKE, Kubernetes manifests, Helm values, local compose stack |
| `script/` | Run orchestration, the evidence validator and the README renderer |

## Running it

Tests, including Flink MiniCluster, Spark local and container-based end-to-end
tests (needs Docker):

```bash
mvn verify
```

The whole pipeline on a local compose stack at small scale:

```bash
script/compose_e2e.sh
```

On GKE, with `PROJECT` set and Terraform state in `deploy/terraform`:

```bash
PROJECT=gcp-project-id script/gke_up.sh
```

```bash
script/evidence_run.sh --name parity-load --records 18000000 --rate 24000
```

```bash
script/recovery_chain.sh --name recovery --plan full
```

```bash
script/features_run.sh --name features --records 4800000 --rate 24000
```

Each run script parses and records its settings, runs preflight checks on the
cluster and Prometheus before and after, and writes its raw files to
`evidence/NAME` only once the run is complete. Recheck any published result
with:

```bash
python3 script/validate_evidence.py check evidence/*
```
