package streamline.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

class RulesTest {
  private static Event at(long eventTime, long produceTime) {
    return new Event("e", 1, 1, eventTime, produceTime, 1, 1, null);
  }

  @Test
  void lateIsStrictlyBeyondTheBound() {
    assertFalse(Rules.isLate(at(0, Rules.LATENESS_MS)));
    assertTrue(Rules.isLate(at(0, Rules.LATENESS_MS + 1)));
    assertFalse(Rules.isLate(at(5_000, 0)));
  }

  @Test
  void windowsFloorTowardNegativeInfinity() {
    assertEquals(0, Rules.windowStart(0));
    assertEquals(0, Rules.windowStart(59_999));
    assertEquals(60_000, Rules.windowStart(60_000));
    assertEquals(-60_000, Rules.windowStart(-1));
  }
}
