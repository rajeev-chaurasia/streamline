package streamline.harness;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/**
 * Checks a run's tables against what the generator says it sent, entirely
 * in Trino SQL. Window aggregates come from four places that must agree:
 * the generator's expectation, the stream's table, the replay's table, and a
 * recomputation in SQL straight from the stream's raw events, which does not
 * go through the shared Java layer at all.
 */
public final class Validation {
  private final Trino trino;
  private final String ns;

  public Validation(Trino trino, String namespace) {
    this.trino = trino;
    this.ns = "lake." + namespace;
  }

  /** Copies the generator's expectation into the run's namespace so SQL can join against it. */
  public void loadExpected(Path dir) throws SQLException, IOException {
    trino.execute("DROP TABLE IF EXISTS " + ns + ".expected_aggs");
    trino.execute("DROP TABLE IF EXISTS " + ns + ".expected_partitions");
    trino.execute("CREATE TABLE " + ns + ".expected_aggs (category integer, window_start_ms bigint, "
        + "event_count bigint, value_sum bigint, value_min bigint, value_max bigint, v2_count bigint)");
    trino.execute("CREATE TABLE " + ns + ".expected_partitions (hour bigint, bucket integer, row_count bigint)");
    insertCsv(ns + ".expected_aggs", dir.resolve("expected_aggs.csv"));
    insertCsv(ns + ".expected_partitions", dir.resolve("expected_partitions.csv"));
  }

  private void insertCsv(String table, Path csv) throws SQLException, IOException {
    List<String> lines = Files.readAllLines(csv);
    for (int i = 1; i < lines.size(); i += 500) {
      List<String> values = new ArrayList<>();
      for (String line : lines.subList(i, Math.min(i + 500, lines.size()))) {
        if (!line.matches("[-0-9,]+")) {
          throw new IllegalArgumentException(csv + " holds a non-numeric row: " + line);
        }
        values.add("(" + line + ")");
      }
      trino.execute("INSERT INTO " + table + " VALUES " + String.join(",", values));
    }
  }

  public static String millis(String col) {
    return "CAST(to_unixtime(" + col + ") * 1000 AS bigint)";
  }

  /** One row per window where any of the four sources is missing it or disagrees on any field. */
  public List<Map<String, Object>> divergentWindows() throws SQLException {
    String agg = "event_count c, value_sum s, value_min mn, value_max mx, v2_count v";
    return trino.rows("""
        WITH e AS (SELECT category, window_start_ms w, %1$s FROM %2$s.expected_aggs),
        st AS (SELECT category, %3$s w, %1$s FROM %2$s.agg_stream),
        ba AS (SELECT category, %3$s w, %1$s FROM %2$s.agg_batch),
        sq AS (SELECT category, %4$s w, count(*) c, sum(value) s, min(value) mn, max(value) mx,
                      count_if(schema_version >= 2) v
               FROM %2$s.events GROUP BY 1, 2),
        k AS (SELECT category, w FROM e UNION SELECT category, w FROM st
              UNION SELECT category, w FROM ba UNION SELECT category, w FROM sq)
        SELECT k.category, k.w AS window_start_ms,
               e.c IS NOT NULL AS in_expected,
               coalesce((st.c, st.s, st.mn, st.mx, st.v) = (e.c, e.s, e.mn, e.mx, e.v), false) AS stream_ok,
               coalesce((ba.c, ba.s, ba.mn, ba.mx, ba.v) = (e.c, e.s, e.mn, e.mx, e.v), false) AS batch_ok,
               coalesce((sq.c, sq.s, sq.mn, sq.mx, sq.v) = (e.c, e.s, e.mn, e.mx, e.v), false) AS sql_ok
        FROM k
        LEFT JOIN e ON e.category = k.category AND e.w = k.w
        LEFT JOIN st ON st.category = k.category AND st.w = k.w
        LEFT JOIN ba ON ba.category = k.category AND ba.w = k.w
        LEFT JOIN sq ON sq.category = k.category AND sq.w = k.w
        WHERE NOT coalesce(
            (st.c, st.s, st.mn, st.mx, st.v) = (e.c, e.s, e.mn, e.mx, e.v)
            AND (ba.c, ba.s, ba.mn, ba.mx, ba.v) = (e.c, e.s, e.mn, e.mx, e.v)
            AND (sq.c, sq.s, sq.mn, sq.mx, sq.v) = (e.c, e.s, e.mn, e.mx, e.v), false)
        ORDER BY 1, 2
        """.formatted(agg, ns, millis("window_start"), millis("date_trunc('minute', event_time)")));
  }

  /**
   * Partitions the generator says must exist, by table, that hold no live
   * rows, plus partitions with a different row count. Counted from the rows
   * rather than from partition metadata, which still lists a partition whose
   * rows were all deleted.
   */
  public List<Map<String, Object>> partitionProblems() throws SQLException {
    List<Map<String, Object>> out = new ArrayList<>();
    out.addAll(trino.rows("""
        WITH f AS (SELECT %2$s / 3600000 hour,
                          CAST(regexp_extract("$partition", 'source_id_bucket=(\\d+)', 1) AS integer) bucket,
                          count(*) record_count
                   FROM %1$s.events GROUP BY 1, 2)
        SELECT 'events' AS table_name, e.hour, e.bucket, e.row_count AS expected_rows, f.record_count AS found_rows
        FROM %1$s.expected_partitions e LEFT JOIN f ON f.hour = e.hour AND f.bucket = e.bucket
        WHERE f.record_count IS NULL OR f.record_count <> e.row_count
        ORDER BY 2, 3
        """.formatted(ns, millis("event_time"))));
    for (String t : new String[] {"agg_stream", "agg_batch"}) {
      out.addAll(trino.rows("""
          WITH e AS (SELECT DISTINCT window_start_ms / 3600000 hour FROM %1$s.expected_aggs),
          f AS (SELECT DISTINCT %3$s / 3600000 hour FROM %1$s.%2$s)
          SELECT '%2$s' AS table_name, e.hour, CAST(NULL AS integer) bucket,
                 CAST(NULL AS bigint) expected_rows, CAST(NULL AS bigint) found_rows
          FROM e LEFT JOIN f ON f.hour = e.hour WHERE f.hour IS NULL
          ORDER BY 2
          """.formatted(ns, t, millis("window_start"))));
    }
    return out;
  }

  public Map<String, Object> report() throws SQLException {
    List<Map<String, Object>> windows = divergentWindows();
    List<Map<String, Object>> partitions = partitionProblems();
    Map<String, Object> r = new LinkedHashMap<>();
    r.put("divergent_windows", windows.size());
    r.put("missing_partitions", partitions.stream().filter(p -> p.get("found_rows") == null).count());
    r.put("partitions_with_wrong_rows", partitions.stream().filter(p -> p.get("found_rows") != null).count());
    r.put("expected_windows", trino.count("SELECT count(*) FROM " + ns + ".expected_aggs"));
    r.put("expected_partitions", trino.count("SELECT count(*) FROM " + ns + ".expected_partitions"));
    r.put("events_rows", trino.count("SELECT count(*) FROM " + ns + ".events"));
    r.put("events_duplicate_ids", trino.count(
        "SELECT count(*) - count(DISTINCT event_id) FROM " + ns + ".events"));
    r.put("events_late_rows", trino.count("SELECT count(*) FROM " + ns + ".events_late"));
    r.put("watermark_late_rows", trino.count("SELECT count(*) FROM " + ns + ".watermark_late"));
    r.put("windows", windows);
    r.put("partitions", partitions);
    return r;
  }

  /** True when nothing is missing, nothing disagrees, and the stream held no id twice. */
  public static boolean clean(Map<String, Object> report) {
    for (String k : new String[] {"divergent_windows", "missing_partitions", "partitions_with_wrong_rows",
        "events_duplicate_ids", "watermark_late_rows"}) {
      if (((Number) report.get(k)).longValue() != 0) {
        return false;
      }
    }
    return true;
  }
}
