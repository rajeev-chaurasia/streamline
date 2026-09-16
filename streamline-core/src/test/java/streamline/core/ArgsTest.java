package streamline.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.util.Set;
import org.junit.jupiter.api.Test;

class ArgsTest {
  private static final Set<String> ALLOWED = Set.of("rate", "records");

  @Test
  void readsKnownFlags() {
    Args a = Args.parse(new String[] {"--rate", "24000", "--records", "18000000"}, ALLOWED);
    assertEquals(24_000, a.getLong("rate"));
    assertEquals(7, a.getLong("missing-but-defaulted", 7));
  }

  @Test
  void refusesAnythingItDoesNotUnderstand() {
    String[][] bad = {
      {"--rat", "1"},
      {"--rate"},
      {"--rate", "--records", "1"},
      {"--rate", "1", "stray"},
      {"--rate 24000 --records 18000000"},
      {"--rate", "1", "--rate", "2"},
    };
    for (String[] argv : bad) {
      assertThrows(IllegalArgumentException.class, () -> Args.parse(argv, ALLOWED), String.join(" ", argv));
    }
  }
}
