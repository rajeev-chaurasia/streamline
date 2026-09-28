package streamline.harness;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.TreeSet;
import streamline.core.Event;
import streamline.core.Rules;
import streamline.lake.Tables;

/**
 * Damages a finished run's tables the way a lost write and a bad repair
 * would, so a control can show validation reports exactly that damage and
 * reconciliation undoes it: one events partition deleted and three stream
 * aggregate windows changed. The deleted rows also change the SQL
 * recomputation of every window they fell in, so those windows are recorded
 * too: the damage the validator should report is all of them together.
 */
public final class Tamper {
  static final int CHANGED_WINDOWS = 3;

  private Tamper() {}

  public static Map<String, Object> apply(Trino t, String ns, Path expected) throws SQLException, IOException {
    String[] partition = Files.readAllLines(expected.resolve("expected_partitions.csv")).get(1).split(",");
    long hour = Long.parseLong(partition[0]);
    int bucket = Integer.parseInt(partition[1]);
    String events = "lake." + ns + ".events";
    String inHour = Validation.millis("event_time") + " / 3600000 = " + hour;
    List<String> sources = new ArrayList<>();
    for (Map<String, Object> r : t.rows("SELECT DISTINCT source_id FROM " + events + " WHERE " + inHour)) {
      int id = ((Number) r.get("source_id")).intValue();
      if (Tables.partitionOf(new Event("x", id, 0, hour * 3_600_000L, 0, 0, 1, null)).bucket() == bucket) {
        sources.add(Integer.toString(id));
      }
    }
    String victim = inHour + " AND source_id IN (" + String.join(",", sources) + ")";
    TreeSet<String> sqlWindows = new TreeSet<>();
    for (Map<String, Object> r : t.rows("SELECT DISTINCT category, " + Validation.millis("event_time")
        + " / " + Rules.WINDOW_MS + " * " + Rules.WINDOW_MS + " AS window_start_ms FROM " + events + " WHERE " + victim)) {
      sqlWindows.add(r.get("category") + "/" + r.get("window_start_ms"));
    }
    long deleted = t.count("SELECT count(*) FROM " + events + " WHERE " + victim);
    t.execute("DELETE FROM " + events + " WHERE " + victim);

    List<String> aggLines = Files.readAllLines(expected.resolve("expected_aggs.csv"));
    TreeSet<String> streamWindows = new TreeSet<>();
    for (String line : aggLines.subList(1, 1 + CHANGED_WINDOWS)) {
      String[] f = line.split(",");
      t.execute("UPDATE lake." + ns + ".agg_stream SET value_sum = value_sum + 1 WHERE category = " + f[0]
          + " AND " + Validation.millis("window_start") + " = " + f[1]);
      streamWindows.add(f[0] + "/" + f[1]);
    }
    TreeSet<String> all = new TreeSet<>(sqlWindows);
    all.addAll(streamWindows);
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("deleted_partition", Map.of("hour", hour, "bucket", bucket));
    out.put("deleted_events", deleted);
    out.put("changed_stream_windows", List.copyOf(streamWindows));
    out.put("windows_the_deletion_touches", List.copyOf(sqlWindows));
    out.put("expected_missing_partitions", 1);
    out.put("expected_divergent_windows", all.size());
    return out;
  }
}
