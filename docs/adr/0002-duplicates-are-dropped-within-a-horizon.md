# 0002 Duplicates are dropped within a horizon

## Context

Producers retry, so the same event can reach Kafka twice. The stream cannot
remember every id forever; the replay can deduplicate its whole range.

## Decision

The dedup key is the event id (`Rules.dedupKey`). The stream keeps ids in
keyed state with a ten minute time to live; the replay keeps the first copy of
each id over the whole range. Copies of an id carry identical bytes, so which
copy survives does not matter.

The contract that makes the two agree is on the producer side: a resend
follows its original by at most ten seconds (`Rules.MAX_DUPLICATE_GAP_MS`),
far inside the horizon. The generator enforces it, and its test checks every
resend's gap.

## Costs

- Dedup state is large: every id seen in the last ten minutes, megabytes even
  in tests. The JobManager's in-memory checkpoint storage refused it, so the
  job requires a checkpoint directory on durable storage. The test that kills
  TaskManagers found this.
- A producer that resends after the horizon would make the stream count an
  event twice. The SQL recomputation over the stream's raw events would show
  it as duplicate ids and as divergent windows.
