package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class TamperTest {
  @TempDir Path dir;

  @Test
  void validationReportsExactlyTheDamageTamperRecords() throws Exception {
    try (LakeStack stack = new LakeStack()) {
      ValidationTest.stack = stack;
      try (Trino t = new Trino(stack.trinoUrl())) {
        ValidationTest.seed(t, "damaged", dir);
        Map<String, Object> damage = Tamper.apply(t, "damaged", dir);
        Validation v = new Validation(t, "damaged");
        v.loadExpected(dir);
        Map<String, Object> r = v.report();

        assertEquals(3, ((List<?>) damage.get("changed_stream_windows")).size(), damage.toString());
        assertEquals(1L, ((Number) r.get("missing_partitions")).longValue(), r.toString());
        assertEquals(((Number) damage.get("expected_divergent_windows")).longValue(),
            ((Number) r.get("divergent_windows")).longValue(), damage + " vs " + r);
      }
    }
  }
}
