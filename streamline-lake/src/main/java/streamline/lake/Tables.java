package streamline.lake;

import java.util.Map;
import org.apache.iceberg.PartitionSpec;
import org.apache.iceberg.Schema;
import org.apache.iceberg.TableProperties;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.Namespace;
import org.apache.iceberg.catalog.SupportsNamespaces;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.exceptions.CommitFailedException;
import org.apache.iceberg.types.Types;
import org.apache.iceberg.util.BucketUtil;
import streamline.core.Event;

/**
 * Every table a run writes, defined once for the stream, the replay and the
 * validation queries. Each run gets its own namespace so runs never read
 * each other's rows.
 */
public final class Tables {
  public static final String EVENTS = "events";
  public static final String EVENTS_LATE = "events_late";
  /** On-time events the stream's windows refused; the watermark proof says this stays empty. */
  public static final String WATERMARK_LATE = "watermark_late";
  public static final String AGG_STREAM = "agg_stream";
  public static final String AGG_BATCH = "agg_batch";

  public static final int EVENT_BUCKETS = 8;

  /** Added by schema version 2 of the event; optional so version 1 rows stay valid. */
  public static final String UNIT = "unit";

  public static final Schema EVENT_SCHEMA = new Schema(
      Types.NestedField.required(1, "event_id", Types.StringType.get()),
      Types.NestedField.required(2, "source_id", Types.IntegerType.get()),
      Types.NestedField.required(3, "category", Types.IntegerType.get()),
      Types.NestedField.required(4, "event_time", Types.TimestampType.withZone()),
      Types.NestedField.required(5, "produce_time", Types.TimestampType.withZone()),
      Types.NestedField.required(6, "value", Types.LongType.get()),
      Types.NestedField.required(7, "schema_version", Types.IntegerType.get()));

  public static final Schema AGG_SCHEMA = new Schema(
      Types.NestedField.required(1, "category", Types.IntegerType.get()),
      Types.NestedField.required(2, "window_start", Types.TimestampType.withZone()),
      Types.NestedField.required(3, "event_count", Types.LongType.get()),
      Types.NestedField.required(4, "value_sum", Types.LongType.get()),
      Types.NestedField.required(5, "value_min", Types.LongType.get()),
      Types.NestedField.required(6, "value_max", Types.LongType.get()),
      Types.NestedField.required(7, "v2_count", Types.LongType.get()));

  public static final PartitionSpec EVENT_SPEC = PartitionSpec.builderFor(EVENT_SCHEMA)
      .hour("event_time").bucket("source_id", EVENT_BUCKETS).build();

  public static final PartitionSpec AGG_SPEC = PartitionSpec.builderFor(AGG_SCHEMA)
      .hour("window_start").build();

  private static final Map<String, String> PROPS = Map.of(
      TableProperties.FORMAT_VERSION, "2",
      TableProperties.DEFAULT_FILE_FORMAT, "parquet");

  private Tables() {}

  public static TableIdentifier id(String namespace, String table) {
    return TableIdentifier.of(Namespace.of(namespace), table);
  }

  /** Creates the run's namespace and tables if they do not exist yet. */
  public static void ensure(Catalog catalog, String namespace) {
    Namespace ns = Namespace.of(namespace);
    if (catalog instanceof SupportsNamespaces n && !n.namespaceExists(ns)) {
      n.createNamespace(ns);
    }
    for (String t : new String[] {EVENTS, EVENTS_LATE, WATERMARK_LATE}) {
      if (!catalog.tableExists(id(namespace, t))) {
        catalog.createTable(id(namespace, t), EVENT_SCHEMA, EVENT_SPEC, PROPS);
      }
    }
    for (String t : new String[] {AGG_STREAM, AGG_BATCH}) {
      if (!catalog.tableExists(id(namespace, t))) {
        catalog.createTable(id(namespace, t), AGG_SCHEMA, AGG_SPEC, PROPS);
      }
    }
  }

  /**
   * Adds the version 2 column to every events table. Additive and optional
   * only: old rows read it as null and old writers keep working until they
   * restart with the new schema.
   */
  public static void evolve(Catalog catalog, String namespace) {
    for (String t : new String[] {EVENTS, EVENTS_LATE, WATERMARK_LATE}) {
      // A schema change is not retried by Iceberg, and the stream commits
      // every second, so the loaded table is often stale by commit time.
      for (int attempt = 1; ; attempt++) {
        var table = catalog.loadTable(id(namespace, t));
        if (table.schema().findField(UNIT) != null) {
          break;
        }
        try {
          table.updateSchema().addColumn(UNIT, Types.StringType.get()).commit();
          break;
        } catch (CommitFailedException e) {
          if (attempt == 10) {
            throw e;
          }
        }
      }
    }
  }

  public static boolean hasUnit(Catalog catalog, String namespace) {
    return catalog.loadTable(id(namespace, EVENTS)).schema().findField(UNIT) != null;
  }

  /** The (hour, bucket) partition an on-time event lands in, as Iceberg computes it. */
  public static Partition partitionOf(Event e) {
    long hour = Math.floorDiv(e.eventTimeMs(), 3_600_000L);
    int bucket = (BucketUtil.hash(e.sourceId()) & Integer.MAX_VALUE) % EVENT_BUCKETS;
    return new Partition(hour, bucket);
  }

  public record Partition(long hour, int bucket) implements Comparable<Partition> {
    @Override
    public int compareTo(Partition o) {
      int c = Long.compare(hour, o.hour);
      return c != 0 ? c : Integer.compare(bucket, o.bucket);
    }
  }
}
