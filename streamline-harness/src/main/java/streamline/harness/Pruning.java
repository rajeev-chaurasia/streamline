package streamline.harness;

import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.Map;

/**
 * Runs the same aggregate twice, once over the whole events table and once
 * filtered to one hour and one source, and keeps what Trino reports it read.
 * The filter matches the table's partitioning (hour of event time, bucket of
 * source), so the pruned query should open only that partition's files.
 */
public final class Pruning {
  private Pruning() {}

  public static Map<String, Object> measure(Trino trino, String namespace) throws SQLException {
    String table = "lake." + namespace + ".events";
    Map<String, Object> probe = trino.rows("SELECT source_id, date_trunc('hour', event_time) h FROM " + table
        + " ORDER BY event_id LIMIT 1").get(0);
    String full = "SELECT count(*), sum(value) FROM " + table;
    String pruned = full + " WHERE source_id = " + probe.get("source_id")
        + " AND event_time >= TIMESTAMP '" + probe.get("h") + "'"
        + " AND event_time < TIMESTAMP '" + probe.get("h") + "' + INTERVAL '1' HOUR";
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("full", trino.stats(full));
    out.put("pruned", trino.stats(pruned));
    return out;
  }
}
