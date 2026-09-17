package streamline.core;

/**
 * One record as both engines see it after decoding. {@code unit} is null for
 * schema version 1, which predates the field.
 */
public record Event(
    String eventId,
    int sourceId,
    int category,
    long eventTimeMs,
    long produceTimeMs,
    long value,
    int schemaVersion,
    String unit) implements java.io.Serializable {

  /**
   * Category of the records a producer writes once per partition after its
   * data, so that a streaming job's watermark passes the last window. They
   * carry no data and never reach a table.
   */
  public static final int TICK = -1;

  public boolean isTick() {
    return category == TICK;
  }
}
