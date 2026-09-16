package streamline.core;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * The shared rules applied in their defined order on one thread: decode,
 * skip ticks, drop repeated ids, divert late events, aggregate per window.
 * Engine tests compare against it on small inputs; it is the definition
 * both jobs implement at scale.
 */
public final class ReferencePipeline {
  private ReferencePipeline() {}

  public record Result(
      Map<WindowKey, Aggregate> windows,
      List<Event> onTime,
      List<Event> late,
      long duplicates,
      long malformed,
      long ticks) {}

  public static Result run(List<byte[]> records) {
    Set<String> seen = new HashSet<>();
    Map<WindowKey, Aggregate> windows = new TreeMap<>();
    List<Event> onTime = new ArrayList<>();
    List<Event> late = new ArrayList<>();
    long duplicates = 0;
    long malformed = 0;
    long ticks = 0;
    for (byte[] raw : records) {
      Event e;
      try {
        e = EventCodec.decode(raw);
      } catch (EventCodec.MalformedEventException ex) {
        malformed++;
        continue;
      }
      if (e.isTick()) {
        ticks++;
        continue;
      }
      if (!seen.add(Rules.dedupKey(e))) {
        duplicates++;
        continue;
      }
      if (Rules.isLate(e)) {
        late.add(e);
        continue;
      }
      onTime.add(e);
      windows.merge(Rules.windowOf(e), Aggregate.of(e), Aggregate::merge);
    }
    return new Result(windows, onTime, late, duplicates, malformed, ticks);
  }
}
