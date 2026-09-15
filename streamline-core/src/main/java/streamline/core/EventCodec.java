package streamline.core;

import java.nio.charset.StandardCharsets;

/**
 * The wire format on the Kafka topic: a version tag followed by
 * pipe-separated fields. Version 2 appends {@code unit}. The format is kept
 * free of any library so that the shared layer depends on the JDK alone.
 */
public final class EventCodec {
  private static final int V1_FIELDS = 7;
  private static final int V2_FIELDS = 8;

  private EventCodec() {}

  public static byte[] encode(Event e) {
    StringBuilder b = new StringBuilder(96)
        .append('v').append(e.schemaVersion()).append('|')
        .append(e.eventId()).append('|')
        .append(e.sourceId()).append('|')
        .append(e.category()).append('|')
        .append(e.eventTimeMs()).append('|')
        .append(e.produceTimeMs()).append('|')
        .append(e.value());
    if (e.schemaVersion() >= 2) {
      if (e.unit() != null && e.unit().indexOf('|') >= 0) {
        throw new IllegalArgumentException("unit may not contain '|'");
      }
      b.append('|').append(e.unit() == null ? "" : e.unit());
    }
    return b.toString().getBytes(StandardCharsets.UTF_8);
  }

  public static Event decode(byte[] bytes) {
    if (bytes == null) {
      throw new MalformedEventException("empty record");
    }
    String[] f = new String(bytes, StandardCharsets.UTF_8).split("\\|", -1);
    int version = switch (f[0]) {
      case "v1" -> 1;
      case "v2" -> 2;
      default -> throw new MalformedEventException("unknown schema tag " + f[0]);
    };
    int expected = version == 1 ? V1_FIELDS : V2_FIELDS;
    if (f.length != expected) {
      throw new MalformedEventException("v" + version + " needs " + expected + " fields, got " + f.length);
    }
    try {
      String unit = version >= 2 && !f[7].isEmpty() ? f[7] : null;
      return new Event(f[1], Integer.parseInt(f[2]), Integer.parseInt(f[3]),
          Long.parseLong(f[4]), Long.parseLong(f[5]), Long.parseLong(f[6]), version, unit);
    } catch (NumberFormatException ex) {
      throw new MalformedEventException("bad number: " + ex.getMessage());
    }
  }

  public static final class MalformedEventException extends RuntimeException {
    private static final long serialVersionUID = 1L;

    public MalformedEventException(String message) {
      super(message);
    }
  }
}
