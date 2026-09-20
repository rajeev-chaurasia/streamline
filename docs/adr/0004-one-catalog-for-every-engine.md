# 0004 One Iceberg catalog over JDBC for every engine

## Decision

Flink, Spark, Trino and the harness all open the same Iceberg JDBC catalog,
named `lake`, backed by Postgres in the compose stack and on GKE and by SQLite
in tests. One properties file format configures it everywhere, so no engine
has a code path that only one environment exercises.

Spark's catalog runs with table caching off. The stream commits every few
seconds, and a cached table would hand a Spark session a snapshot from before
commits it has to see. The compaction test found this: its check after the
rewrite read the cached snapshot from before it.

## Alternatives

A REST catalog would add a service to run and fail; a Hive metastore would add
two. JDBC needs only the Postgres the evidence cluster already runs.

## Costs

The catalog is one Postgres instance with no failover (see the non-goals).
