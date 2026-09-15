package streamline.core;

import java.io.Serializable;

/**
 * Per-window totals. Every field is an exact integer and {@link #merge} is
 * associative and commutative, so the stream's incremental adds and the
 * replay's partial sums across executors reach the same row regardless of
 * order. Sums overflow loudly rather than wrapping silently.
 */
public record Aggregate(long count, long sum, long min, long max, long v2Count) implements Serializable {
  public static final Aggregate EMPTY = new Aggregate(0, 0, Long.MAX_VALUE, Long.MIN_VALUE, 0);

  public static Aggregate of(Event e) {
    return new Aggregate(1, e.value(), e.value(), e.value(), e.schemaVersion() >= 2 ? 1 : 0);
  }

  public Aggregate add(Event e) {
    return merge(of(e));
  }

  public Aggregate merge(Aggregate o) {
    return new Aggregate(
        Math.addExact(count, o.count),
        Math.addExact(sum, o.sum),
        Math.min(min, o.min),
        Math.max(max, o.max),
        Math.addExact(v2Count, o.v2Count));
  }
}
