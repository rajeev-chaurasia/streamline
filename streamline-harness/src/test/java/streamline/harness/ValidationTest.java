package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import streamline.core.Aggregate;
import streamline.core.Event;
import streamline.core.Rules;
import streamline.core.WindowKey;
import streamline.lake.Lake;
import streamline.lake.Tables;
import streamline.load.Expectation;
import streamline.load.Generator;
import streamline.load.Outgoing;

class ValidationTest {
  static LakeStack stack;
  @TempDir Path dir;

  @BeforeAll
  static void start() throws Exception {
    stack = new LakeStack();
  }

  @AfterAll
  static void stop() {
    stack.close();
  }

  /** Writes exactly what the generator expects into every table, through Trino. */
  static Expectation seed(Trino t, String ns, Path dir) throws Exception {
    try (var c = Lake.catalog(stack.lake())) {
      Tables.ensure(c, ns);
    }
    Generator.Config cfg = new Generator.Config(9, 2, 0.05, 0.02, 20_000, Long.MAX_VALUE);
    Expectation exp = new Expectation();
    List<Event> onTime = new ArrayList<>();
    List<Event> late = new ArrayList<>();
    for (int p = 0; p < 2; p++) {
      Generator g = new Generator(cfg, p, 1_500);
      for (long i = 0; !g.done(); i++) {
        Outgoing o = g.next(1_700_000_000_000L + i * 40);
        exp.accept(o);
        if (o.kind() == Outgoing.Kind.DATA) {
          (Rules.isLate(o.event()) ? late : onTime).add(o.event());
        }
      }
    }
    insertEvents(t, ns + ".events", onTime);
    insertEvents(t, ns + ".events_late", late);
    for (String table : new String[] {"agg_stream", "agg_batch"}) {
      List<String> rows = new ArrayList<>();
      for (Map.Entry<WindowKey, Aggregate> w : exp.windows().entrySet()) {
        Aggregate a = w.getValue();
        rows.add("(" + w.getKey().category() + ", " + ts(w.getKey().windowStartMs()) + ", " + a.count() + ", "
            + a.sum() + ", " + a.min() + ", " + a.max() + ", " + a.v2Count() + ")");
      }
      t.execute("INSERT INTO lake." + ns + "." + table + " VALUES " + String.join(",", rows));
    }
    exp.write(dir);
    return exp;
  }

  static String ts(long ms) {
    return "CAST(from_unixtime_nanos(" + ms + " * 1000000) AS timestamp(6) with time zone)";
  }

  static void insertEvents(Trino t, String table, List<Event> events) throws Exception {
    for (int i = 0; i < events.size(); i += 500) {
      List<String> rows = new ArrayList<>();
      for (Event e : events.subList(i, Math.min(i + 500, events.size()))) {
        rows.add("('" + e.eventId() + "', " + e.sourceId() + ", " + e.category() + ", " + ts(e.eventTimeMs())
            + ", " + ts(e.produceTimeMs()) + ", " + e.value() + ", " + e.schemaVersion() + ")");
      }
      t.execute("INSERT INTO " + table + " VALUES " + String.join(",", rows));
    }
  }

  @Test
  void matchingTablesAreClean() throws Exception {
    try (Trino t = new Trino(stack.trinoUrl())) {
      Expectation exp = seed(t, "clean", dir);
      Validation v = new Validation(t, "clean");
      v.loadExpected(dir);
      Map<String, Object> r = v.report();
      assertTrue(Validation.clean(r), r.toString());
      assertEquals((long) exp.windows().size(), r.get("expected_windows"));
      assertEquals((long) exp.partitions().size(), r.get("expected_partitions"));
      assertEquals(exp.late(), r.get("events_late_rows"));

      // The export writes the tables in the generator's format, row for row.
      Export.run(t, "clean", dir);
      String expected = java.nio.file.Files.readString(dir.resolve("expected_aggs.csv"));
      for (String f : new String[] {"stream_aggs.csv.gz", "batch_aggs.csv.gz", "sql_aggs.csv.gz"}) {
        try (var in = new java.util.zip.GZIPInputStream(java.nio.file.Files.newInputStream(dir.resolve(f)))) {
          assertEquals(expected, new String(in.readAllBytes(), java.nio.charset.StandardCharsets.UTF_8), f);
        }
      }
    }
  }

  @Test
  void aDeletedPartitionAndATamperedWindowAreEachCaught() throws Exception {
    try (Trino t = new Trino(stack.trinoUrl())) {
      Expectation exp = seed(t, "tampered", dir);
      Validation v = new Validation(t, "tampered");
      v.loadExpected(dir);
      Tables.Partition victim = exp.partitions().keySet().iterator().next();
      List<String> sources = new ArrayList<>();
      for (int id = 0; id < Generator.SOURCES; id++) {
        if (Tables.partitionOf(new Event("x", id, 0, 0, 0, 0, 1, null)).bucket() == victim.bucket()) {
          sources.add(Integer.toString(id));
        }
      }
      t.execute("DELETE FROM lake.tampered.events WHERE " + Validation.millis("event_time") + " / 3600000 = "
          + victim.hour() + " AND source_id IN (" + String.join(",", sources) + ")");
      WindowKey w = exp.windows().keySet().iterator().next();
      t.execute("UPDATE lake.tampered.agg_stream SET value_sum = value_sum + 1 WHERE category = " + w.category()
          + " AND " + Validation.millis("window_start") + " = " + w.windowStartMs());

      Map<String, Object> r = v.report();
      assertFalse(Validation.clean(r));
      assertEquals(1L, r.get("missing_partitions"), r.toString());
      @SuppressWarnings("unchecked")
      List<Map<String, Object>> windows = (List<Map<String, Object>>) r.get("windows");
      Set<Object> streamBad = new HashSet<>();
      for (Map<String, Object> row : windows) {
        if (!(Boolean) row.get("stream_ok")) {
          streamBad.add(row.get("category") + "/" + row.get("window_start_ms"));
        }
        assertTrue((Boolean) row.get("batch_ok"), "the replay table was not touched: " + row);
      }
      assertEquals(Set.of(w.category() + "/" + w.windowStartMs()), streamBad);
      assertTrue(windows.stream().anyMatch(row -> !(Boolean) row.get("sql_ok")),
          "removing raw events must show in the SQL recomputation");
    }
  }
}
