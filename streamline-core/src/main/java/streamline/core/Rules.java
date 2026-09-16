package streamline.core;

/**
 * The decisions both engines must make the same way. Each reads only the
 * record itself, never arrival order or wall time, which is what lets a
 * stream and a replay of the same records agree.
 */
public final class Rules {
  /**
   * An event is late when it was produced more than this long after it
   * happened. Deciding lateness from two fields of the record, instead of
   * from a watermark, gives the batch replay the same answer the stream got.
   */
  public static final long LATENESS_MS = 30_000;

  public static final long WINDOW_MS = 60_000;

  /**
   * How long the stream remembers an event id. The batch replay
   * deduplicates over its whole range, so the two agree only while every
   * duplicate arrives within this horizon of the first copy; producers
   * resend at most {@link #MAX_DUPLICATE_GAP_MS} later, far inside it.
   */
  public static final long DEDUP_HORIZON_MS = 600_000;

  public static final long MAX_DUPLICATE_GAP_MS = 10_000;

  private Rules() {}

  public static boolean isLate(Event e) {
    return e.produceTimeMs() - e.eventTimeMs() > LATENESS_MS;
  }

  public static long windowStart(long eventTimeMs) {
    return Math.floorDiv(eventTimeMs, WINDOW_MS) * WINDOW_MS;
  }

  public static String dedupKey(Event e) {
    return e.eventId();
  }

  public static WindowKey windowOf(Event e) {
    return new WindowKey(e.category(), windowStart(e.eventTimeMs()));
  }
}
