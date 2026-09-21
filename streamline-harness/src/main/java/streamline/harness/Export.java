package streamline.harness;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.zip.GZIPOutputStream;

/**
 * Writes a run's window tables out as the raw files the evidence validator
 * reads, in the generator's CSV format: the stream's and the replay's
 * tables as stored, and the SQL recomputation from raw events. Also the
 * table counts the validation reports.
 */
public final class Export {
  static final String HEADER = "category,window_start_ms,event_count,value_sum,value_min,value_max,v2_count\n";

  private Export() {}

  public static void run(Trino trino, String namespace, Path out) throws SQLException, IOException {
    String ns = "lake." + namespace;
    String cols = "event_count, value_sum, value_min, value_max, v2_count";
    write(trino, "SELECT category, " + Validation.millis("window_start") + " w, " + cols + " FROM " + ns
        + ".agg_stream ORDER BY 1, 2", out.resolve("stream_aggs.csv.gz"));
    write(trino, "SELECT category, " + Validation.millis("window_start") + " w, " + cols + " FROM " + ns
        + ".agg_batch ORDER BY 1, 2", out.resolve("batch_aggs.csv.gz"));
    write(trino, "SELECT category, " + Validation.millis("date_trunc('minute', event_time)") + " w, count(*), "
        + "sum(value), min(value), max(value), count_if(schema_version >= 2) FROM " + ns
        + ".events GROUP BY 1, 2 ORDER BY 1, 2", out.resolve("sql_aggs.csv.gz"));
    Map<String, Object> tables = new LinkedHashMap<>();
    tables.put("events_rows", trino.count("SELECT count(*) FROM " + ns + ".events"));
    tables.put("events_duplicate_ids", trino.count("SELECT count(*) - count(DISTINCT event_id) FROM " + ns + ".events"));
    tables.put("events_late_rows", trino.count("SELECT count(*) FROM " + ns + ".events_late"));
    tables.put("watermark_late_rows", trino.count("SELECT count(*) FROM " + ns + ".watermark_late"));
    Main.JSON.writeValue(out.resolve("tables.json").toFile(), tables);
  }

  private static void write(Trino trino, String sql, Path file) throws SQLException, IOException {
    List<Map<String, Object>> rows = trino.rows(sql);
    try (Writer w = new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(file)), StandardCharsets.UTF_8)) {
      w.write(HEADER);
      for (Map<String, Object> r : rows) {
        w.write(String.join(",", r.values().stream().map(String::valueOf).toList()) + "\n");
      }
    }
  }
}
