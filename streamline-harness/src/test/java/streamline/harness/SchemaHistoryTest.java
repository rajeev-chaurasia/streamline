package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import streamline.lake.Lake;
import streamline.lake.Tables;

class SchemaHistoryTest {
  @TempDir Path dir;

  @Test
  void commitsAndRowsAreCountedPerSchema() throws Exception {
    try (LakeStack stack = new LakeStack()) {
      ValidationTest.stack = stack;
      try (Trino t = new Trino(stack.trinoUrl()); var c = Lake.catalog(stack.lake())) {
        ValidationTest.seed(t, "evolved", dir);
        Tables.evolve(c, "evolved");
        t.execute("INSERT INTO lake.evolved.events VALUES ('v2-only', 1, 1, " + ValidationTest.ts(1_700_000_000_000L)
            + ", " + ValidationTest.ts(1_700_000_000_000L) + ", 5, 2, 'ms')");
        Map<String, Object> m = SchemaHistory.measure(c, t, "evolved");

        assertEquals(2, ((List<?>) m.get("schemas")).size(), m.toString());
        @SuppressWarnings("unchecked")
        Map<String, Long> commits = (Map<String, Long>) m.get("snapshots_by_schema");
        assertEquals(2, commits.size(), m.toString());
        @SuppressWarnings("unchecked")
        List<Map<String, Object>> rows = (List<Map<String, Object>>) m.get("rows_by_version");
        assertEquals(2, rows.size(), m.toString());
        assertEquals(0L, ((Number) rows.get(0).get("with_unit")).longValue(), m.toString());
        assertEquals(1L, ((Number) rows.get(1).get("rows")).longValue(), m.toString());
        assertEquals(1L, ((Number) rows.get(1).get("with_unit")).longValue(), m.toString());
      }
    }
  }
}
