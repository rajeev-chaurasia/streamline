package streamline.core;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import java.nio.charset.StandardCharsets;
import org.junit.jupiter.api.Test;

class EventCodecTest {
  @Test
  void roundTripsBothVersions() {
    Event v1 = new Event("00ab", 7, 3, 1_000, 2_000, -5, 1, null);
    Event v2 = new Event("00ac", 8, 4, 1_000, 2_000, 9, 2, "ms");
    assertEquals(v1, EventCodec.decode(EventCodec.encode(v1)));
    assertEquals(v2, EventCodec.decode(EventCodec.encode(v2)));
  }

  @Test
  void version2WithoutUnitDecodesToNull() {
    Event v2 = new Event("00ad", 8, 4, 1_000, 2_000, 9, 2, null);
    assertEquals(v2, EventCodec.decode(EventCodec.encode(v2)));
  }

  @Test
  void rejectsWhatItCannotRead() {
    for (String bad : new String[] {"", "v3|a|1|1|1|1|1", "v1|a|1|1|1|1", "v2|a|1|1|1|1|1", "v1|a|x|1|1|1|1"}) {
      assertThrows(EventCodec.MalformedEventException.class,
          () -> EventCodec.decode(bad.getBytes(StandardCharsets.UTF_8)), bad);
    }
  }
}
