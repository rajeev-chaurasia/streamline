# 0006 A fault counts only when it landed

## Context

A recovery run proves something only if the fault hit live work. A Spark
replay of 2.4 million records can finish in under a minute, so a kill timed
from the start of a run can fire after the job is done. A kill meant to land
inside a checkpoint can land between two. Both would leave a clean result
that says nothing about recovery.

## Decision

Every injection is followed by a check of the system's own records, and only
an injection that passes it counts toward the 30 runs:

| Kind | Proof |
|---|---|
| Spark executor kill | Spark's REST API lists the executor as removed after the kill, and at least one task failed |
| Flink TaskManager kill | Flink's exception history has a failure after the kill |
| Flink JobManager kill | the job restored from a checkpoint after the kill; a killed JobManager loses its exception history, so a restore is the record that survives |
| TaskManager kill in a checkpoint | a failure, and a checkpoint that failed, after the kill |
| Checkpoint storage cutoff | a failure, and a checkpoint that failed, after the cutoff began |
| Kafka broker kill or isolation | a partition of the run's topic changed leader or lost a replica from its ISR |
| KRaft controller kill | the metadata quorum elected a different leader |

An injection without its proof is recorded with `landed: false` and the
proof it did find, and the run is repeated with a new seeded time. Missed
injections stay in `injections.jsonl`; the validator requires every counted
run to carry its proof and recomputes the counts from the raw files.

Kills that need live work trigger on it: the executor kill waits until the
replay has a running stage, and the checkpoint kill waits until Flink reports
a checkpoint in progress. Executor kill runs replay 12 million records rather
than 2.4 million, so the replay lasts minutes.

## Why a storage cutoff and not a frozen TaskManager

The plan froze a TaskManager with SIGSTOP past the checkpoint timeout. Flink's
JVM is process 1 in its container, and Linux ignores SIGSTOP sent to a PID
namespace's first process from inside that namespace, which is where
`kubectl exec` runs. The cutoff reaches the same failure from outside: a
NetworkPolicy lets the TaskManagers reach only the cluster for 150 seconds,
checkpoints to the lake bucket time out, and the job restarts once more fail
than it tolerates.

## Costs

Every missed injection costs a rerun. The chain stops if one fault misses
three times in a row, since that means the trigger, not the timing, is wrong.
