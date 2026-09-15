package streamline.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import org.junit.jupiter.api.Test;

class AggregateTest {
  @Test
  void anyOrderAndAnyGroupingGivesTheSameRow() {
    Random r = new Random(42);
    for (int trial = 0; trial < 500; trial++) {
      List<Event> events = new ArrayList<>();
      int n = 1 + r.nextInt(200);
      for (int i = 0; i < n; i++) {
        events.add(new Event("e" + i, i, 1, 0, 0, r.nextLong(-1_000_000, 1_000_000), 1 + r.nextInt(2), null));
      }
      Aggregate sequential = Aggregate.EMPTY;
      for (Event e : events) {
        sequential = sequential.add(e);
      }
      Collections.shuffle(events, r);
      List<Aggregate> parts = new ArrayList<>();
      Aggregate part = Aggregate.EMPTY;
      for (Event e : events) {
        part = part.add(e);
        if (r.nextInt(7) == 0) {
          parts.add(part);
          part = Aggregate.EMPTY;
        }
      }
      parts.add(part);
      Collections.shuffle(parts, r);
      Aggregate merged = Aggregate.EMPTY;
      for (Aggregate p : parts) {
        merged = r.nextBoolean() ? merged.merge(p) : p.merge(merged);
      }
      assertEquals(sequential, merged);
      assertEquals(n, merged.count());
    }
  }

  @Test
  void emptyIsTheIdentity() {
    Aggregate a = Aggregate.of(new Event("e", 1, 1, 0, 0, 5, 2, "x"));
    assertEquals(a, a.merge(Aggregate.EMPTY));
    assertEquals(a, Aggregate.EMPTY.merge(a));
  }

  @Test
  void overflowFailsInsteadOfWrapping() {
    Aggregate big = new Aggregate(1, Long.MAX_VALUE, 0, 0, 0);
    assertThrows(ArithmeticException.class, () -> big.merge(big));
  }
}
