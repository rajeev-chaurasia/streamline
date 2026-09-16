package streamline.core;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.charset.StandardCharsets;
import java.util.List;
import org.junit.jupiter.api.Test;

class ReferencePipelineTest {
  private static byte[] ev(String id, int category, long eventTime, long produceTime, long value) {
    return EventCodec.encode(new Event(id, 1, category, eventTime, produceTime, value, 1, null));
  }

  @Test
  void appliesTheRulesInOrder() {
    byte[] a = ev("a", 1, 10_000, 15_000, 5);
    List<byte[]> records = List.of(
        a,
        ev("b", 1, 70_000, 71_000, 7),
        a,
        ev("c", 1, 0, 200_000, 100),
        ev("c", 1, 0, 200_000, 100),
        "v9|junk".getBytes(StandardCharsets.UTF_8),
        EventCodec.encode(new Event("t", 1, Event.TICK, 500_000, 400_000, 0, 1, null)));

    ReferencePipeline.Result r = ReferencePipeline.run(records);

    assertEquals(2, r.duplicates());
    assertEquals(1, r.malformed());
    assertEquals(1, r.ticks());
    assertEquals(1, r.late().size());
    assertEquals(2, r.onTime().size());
    assertEquals(new Aggregate(1, 5, 5, 5, 0), r.windows().get(new WindowKey(1, 0)));
    assertEquals(new Aggregate(1, 7, 7, 7, 0), r.windows().get(new WindowKey(1, 60_000)));
  }

  @Test
  void aDuplicateOfALateEventIsStillOnlyOneLateEvent() {
    byte[] late = ev("x", 2, 0, Rules.LATENESS_MS + 1, 1);
    ReferencePipeline.Result r = ReferencePipeline.run(List.of(late, late));
    assertEquals(1, r.late().size());
    assertEquals(1, r.duplicates());
  }
}
