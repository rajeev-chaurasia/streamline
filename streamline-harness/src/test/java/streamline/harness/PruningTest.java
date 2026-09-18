package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class PruningTest {
  @TempDir Path dir;

  @Test
  void aPartitionFilterReadsAFractionOfTheTable() throws Exception {
    try (LakeStack stack = new LakeStack()) {
      ValidationTest.stack = stack;
      try (Trino t = new Trino(stack.trinoUrl())) {
        ValidationTest.seed(t, "pruning", dir);
        Map<String, Object> m = Pruning.measure(t, "pruning");
        @SuppressWarnings("unchecked")
        Map<String, Object> full = (Map<String, Object>) m.get("full");
        @SuppressWarnings("unchecked")
        Map<String, Object> pruned = (Map<String, Object>) m.get("pruned");
        long fullRows = ((Number) full.get("processed_rows")).longValue();
        long prunedRows = ((Number) pruned.get("processed_rows")).longValue();
        assertTrue(prunedRows > 0 && prunedRows * 4 < fullRows, m.toString());
        assertTrue(((Number) pruned.get("splits")).intValue() < ((Number) full.get("splits")).intValue(), m.toString());
      }
    }
  }
}
