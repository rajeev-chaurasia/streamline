# 0001 Lateness is a rule on the record; the watermark only fires windows

## The question a reviewer asks first

If lateness is decided by a rule on the record, what do the watermarks
actually do?

The watermark decides **when** a window is complete and fires it. It does not
decide **which** events count. The rule on the record decides that, the same
way in both engines. The watermark-late count, checked to be zero in every
run, is the evidence that the watermark never drops an event the rule
accepted.

## Context

A stream sees events in arrival order and has to close windows at some point;
a batch replay sees all of them at once. If the stream's watermark were the
thing that decided an event was too late, the replay could not reproduce the
decision, because it depends on what else had arrived by then. The two paths
would disagree on exactly the events that arrive late.

## Decision

An event is late when `produce_time - event_time > L`, with L = 30 seconds
(`Rules.isLate`). Both fields are in the record, so Flink and Spark make the
same call. Late events go to `events_late` and never into an aggregate.

The stream still needs watermarks to know when a one-minute window is done.
Watermarks are generated per Kafka partition as `max event_time - W`, with
W = L.

## Why the watermark never drops an on-time event

Each partition has exactly one producer, which stamps `produce_time` from its
clock as it creates each record and sends in order with an idempotent
producer, so produce times never decrease along a partition. For a record r
in partition p, every record before it in p has
`event_time <= produce_time <= produce_time(r)`. The watermark when r arrives
is therefore at most `produce_time(r) - W - 1`. If r is on time,
`event_time(r) >= produce_time(r) - L`, and with W = L its window, which ends
after `event_time(r)`, is still open.

Resends carry the original record's bytes and so an older produce time, but
they cannot raise the watermark above that bound, and the dedup step drops
them before they reach a window. Ticks, the one record per partition with an
event time in the future, come last, after every data record.

## How it is checked

- Every run writes the windows' late side output to `watermark_late`. The
  validation reports its row count and treats anything other than zero as a
  failure.
- `nc-parity-short-watermark` runs the stream with W = 5 s < L. The same check
  must then report watermark drops and divergent windows, which shows the
  check can fail.

## Costs

- A window's result is visible about W after the window ends, 30 seconds of
  aggregate latency, chosen in exchange for never firing a window twice.
  Raw events are not delayed by it.
- One producer per partition is a requirement, not a convenience: two
  producers writing one partition could interleave produce times and break
  the bound. The load driver enforces it.
