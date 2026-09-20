# Non-goals

Written before the feature list, so that the scope cannot quietly grow to fit
whatever the measurements turn out to flatter.

## Not a general stream processor

One event shape, one aggregate, one window size. The shared layer proves that
a stream and a replay agree for this pipeline, not for arbitrary SQL or
arbitrary user functions.

## No global streaming dedup

The stream drops repeated event ids within a stated horizon of ten minutes of
state. The replay deduplicates over its whole range. They agree because
producers resend within ten seconds; a duplicate arriving later than the
horizon would be counted twice by the stream. See
[0002](adr/0002-duplicates-are-dropped-within-a-horizon.md).

## No exactly-once outside Iceberg

Exactly once covers Kafka into Iceberg. Nothing downstream of the tables is in
scope.

## Additive schema changes only

A new optional field is supported by evolving the tables and resuming the
stream from a savepoint. Removing, renaming or retyping a field is not.

## No catalog or Postgres failover

The Iceberg catalog lives in one Postgres instance. It is not replicated and
it is not fault-injected; the recovery runs cover executors, checkpoints and
Kafka.

## No managed services

No Dataproc, Managed Kafka or BigLake. Every component runs in the cluster so
that a failure can be injected into it and observed from outside it.

## No performance ceiling claim

24,000 events per second is the load the system was tested at, not the most it
can take.

## No security work

No TLS between components and no authentication on Trino. The evidence
cluster has private nodes and is destroyed after the runs.
