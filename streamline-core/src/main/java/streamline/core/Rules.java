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

  private Rules() {}

  public static boolean isLate(Event e) {
    return e.produceTimeMs() - e.eventTimeMs() > LATENESS_MS;
  }

  public static long windowStart(long eventTimeMs) {
    return Math.floorDiv(eventTimeMs, WINDOW_MS) * WINDOW_MS;
  }

  public static WindowKey windowOf(Event e) {
    return new WindowKey(e.category(), windowStart(e.eventTimeMs()));
  }
}
