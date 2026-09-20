# 0005 Reconciliation rewrites whole hours from Kafka

## Decision

Validation names what is wrong: windows where the stream, the replay or the
SQL recomputation disagree with the generator, and partitions with no live
rows. Reconciliation turns that into hours to rewrite, per table, and a Spark
job recomputes exactly those hours from the run's recorded Kafka range through
the shared rules, replacing each table's flagged partitions in one commit.
Validation then runs again. At most two rounds; a run still wrong after that
is recorded as wrong.

Missing means no live rows, counted from the rows themselves. Partition
metadata still lists a partition whose rows were all deleted, which the
validation test found.

## Why hours

Both kinds of table are partitioned by hour, so an hour is the smallest unit
Iceberg can replace atomically. Rewriting a whole hour also removes any extra
row a wrong path added, which an insert of the missing windows would not.

## Costs

- Repair needs the Kafka range to still be retained.
- Every report is kept, the one before repair especially, so the evidence
  says how many runs needed a repair and not only that the last report was
  clean.
