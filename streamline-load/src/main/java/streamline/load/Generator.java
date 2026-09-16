package streamline.load;

import java.util.Comparator;
import java.util.PriorityQueue;
import java.util.Random;
import streamline.core.Event;
import streamline.core.EventCodec;
import streamline.core.Rules;

/**
 * A seeded stream of records for one Kafka partition. Everything except the
 * clock comes from the seed, so the same seed and the same send times give
 * the same bytes. Exactly {@code budget} records come out, the last a tick.
 */
public final class Generator {
  public static final int CATEGORIES = 64;
  public static final int SOURCES = 10_000;
  public static final long LATE_MIN_MS = 60_000;
  public static final long LATE_MAX_MS = 600_000;

  public record Config(long seed, int partitions, double duplicateRate, double lateRate, long maxDelayMs, long v2From) {
    public Config {
      if (maxDelayMs > Rules.LATENESS_MS) {
        throw new IllegalArgumentException("on-time delay may not exceed the lateness bound");
      }
    }
  }

  private record Pending(long dueMs, long order, Outgoing record) {}

  private final Config cfg;
  private final int partition;
  private final long budget;
  private final Random rng;
  private final PriorityQueue<Pending> pending =
      new PriorityQueue<>(Comparator.comparingLong(Pending::dueMs).thenComparingLong(Pending::order));
  private final int sourcesHere;
  private long sent;
  private long seq;
  private long maxProduceMs = Long.MIN_VALUE;

  public Generator(Config cfg, int partition, long budget) {
    if (budget < 1) {
      throw new IllegalArgumentException("a partition needs room for its tick");
    }
    this.cfg = cfg;
    this.partition = partition;
    this.budget = budget;
    this.rng = new Random(cfg.seed() * 1_000_003L + partition);
    this.sourcesHere = SOURCES / cfg.partitions();
  }

  public boolean done() {
    return sent == budget;
  }

  /** The record to send at {@code nowMs}; call exactly once per send slot. */
  public Outgoing next(long nowMs) {
    if (done()) {
      throw new IllegalStateException("partition " + partition + " already sent its budget");
    }
    maxProduceMs = Math.max(maxProduceMs, nowMs);
    Outgoing out;
    long dataSlots = budget - 1 - sent;
    if (dataSlots == 0) {
      out = tick(nowMs);
    } else if (!pending.isEmpty() && (pending.peek().dueMs() <= nowMs || dataSlots == pending.size())) {
      out = pending.poll().record();
    } else {
      out = data(nowMs, dataSlots - pending.size() >= 2);
    }
    sent++;
    return out;
  }

  private Outgoing data(long nowMs, boolean roomForDuplicate) {
    long delay = rng.nextDouble() < cfg.lateRate()
        ? rng.nextLong(LATE_MIN_MS, LATE_MAX_MS + 1)
        : rng.nextLong(0, cfg.maxDelayMs() + 1);
    int version = seq >= cfg.v2From() ? 2 : 1;
    Event e = new Event(
        Long.toHexString(cfg.seed()) + "-" + partition + "-" + seq++,
        partition + cfg.partitions() * rng.nextInt(sourcesHere),
        rng.nextInt(CATEGORIES),
        nowMs - delay,
        nowMs,
        rng.nextLong(-1_000, 100_000),
        version,
        version >= 2 ? "ms" : null);
    Outgoing o = new Outgoing(partition, e, EventCodec.encode(e), Outgoing.Kind.DATA);
    if (roomForDuplicate && rng.nextDouble() < cfg.duplicateRate()) {
      long gap = rng.nextLong(1, Rules.MAX_DUPLICATE_GAP_MS + 1);
      // A resend repeats the original bytes, as a producer retry would.
      pending.add(new Pending(nowMs + gap, seq,
          new Outgoing(partition, e, o.value(), Outgoing.Kind.DUPLICATE)));
    }
    return o;
  }

  /**
   * The tick's event time is far enough ahead that a streaming job's
   * watermark, trailing event time by the lateness bound, passes the end of
   * every window this partition could have opened.
   */
  private Outgoing tick(long nowMs) {
    long eventTime = maxProduceMs + Rules.WINDOW_MS + Rules.LATENESS_MS + 1_000;
    Event e = new Event(Long.toHexString(cfg.seed()) + "-" + partition + "-tick",
        partition, Event.TICK, eventTime, nowMs, 0, 1, null);
    return new Outgoing(partition, e, EventCodec.encode(e), Outgoing.Kind.TICK);
  }
}
