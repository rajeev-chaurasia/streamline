package streamline.lake;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.time.OffsetDateTime;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.io.CloseableIterable;
import streamline.core.Aggregate;
import streamline.core.WindowKey;

/** Reads tables back through Iceberg directly, without any engine in between. */
public final class TableReader {
  private TableReader() {}

  public static long count(Table t) {
    t.refresh();
    long n = 0;
    try (CloseableIterable<Record> rows = IcebergGenerics.read(t).select("event_id").build()) {
      for (Record ignored : rows) {
        n++;
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return n;
  }

  /** Window rows keyed by (category, window start); a key seen twice is an error. */
  public static Map<WindowKey, Aggregate> aggregates(Table t) {
    t.refresh();
    Map<WindowKey, Aggregate> out = new TreeMap<>();
    try (CloseableIterable<Record> rows = IcebergGenerics.read(t).build()) {
      for (Record r : rows) {
        WindowKey k = new WindowKey((Integer) r.getField("category"),
            ((OffsetDateTime) r.getField("window_start")).toInstant().toEpochMilli());
        Aggregate a = new Aggregate((Long) r.getField("event_count"), (Long) r.getField("value_sum"),
            (Long) r.getField("value_min"), (Long) r.getField("value_max"), (Long) r.getField("v2_count"));
        if (out.put(k, a) != null) {
          throw new IllegalStateException(t.name() + " has two rows for " + k);
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return out;
  }
}
