package streamline.lake;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.lang.reflect.Proxy;
import java.nio.file.Path;
import java.time.Instant;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.HashSet;
import java.util.Map;
import java.util.Random;
import org.apache.iceberg.PartitionKey;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.catalog.TableIdentifier;
import org.apache.iceberg.data.GenericRecord;
import org.apache.iceberg.data.InternalRecordWrapper;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import streamline.core.Event;

class TablesTest {
  @TempDir Path dir;

  static JdbcCatalog catalog(Path dir) {
    return Lake.catalog(Map.of(
        "uri", "jdbc:sqlite:" + dir.resolve("catalog.db"),
        "warehouse", dir.resolve("warehouse").toUri().toString()));
  }

  @Test
  void ensureCreatesEveryTableOnceAndIsSafeToRepeat() {
    JdbcCatalog c = catalog(dir);
    Tables.ensure(c, "run_1");
    Tables.ensure(c, "run_1");
    for (String t : new String[] {Tables.EVENTS, Tables.EVENTS_LATE, Tables.WATERMARK_LATE, Tables.AGG_STREAM, Tables.AGG_BATCH}) {
      assertTrue(c.tableExists(Tables.id("run_1", t)), t);
    }
  }

  /**
   * The stream commits every second while the column is added, so the table
   * the schema change was based on is often stale by the time it commits.
   * Here every table gets another commit between being loaded and evolved.
   */
  @Test
  void evolveSurvivesACommitLandingBetweenLoadAndSchemaChange() {
    JdbcCatalog real = catalog(dir);
    Tables.ensure(real, "busy");
    var raced = new HashSet<TableIdentifier>();
    Catalog racing = (Catalog) Proxy.newProxyInstance(Catalog.class.getClassLoader(), new Class<?>[] {Catalog.class},
        (proxy, method, args) -> {
          Object result = method.invoke(real, args);
          if (method.getName().equals("loadTable") && raced.add((TableIdentifier) args[0])) {
            real.loadTable((TableIdentifier) args[0]).updateProperties().set("raced", "yes").commit();
          }
          return result;
        });
    Tables.evolve(racing, "busy");
    assertTrue(Tables.hasUnit(real, "busy"));
    for (String t : new String[] {Tables.EVENTS_LATE, Tables.WATERMARK_LATE}) {
      assertTrue(real.loadTable(Tables.id("busy", t)).schema().findField(Tables.UNIT) != null, t);
    }
  }

  /** The generator predicts partitions by hand; Iceberg must agree with it. */
  @Test
  void partitionOfMatchesIceberg() {
    PartitionKey key = new PartitionKey(Tables.EVENT_SPEC, Tables.EVENT_SCHEMA);
    InternalRecordWrapper wrapper = new InternalRecordWrapper(Tables.EVENT_SCHEMA.asStruct());
    Random r = new Random(7);
    for (int i = 0; i < 2_000; i++) {
      long t = r.nextLong(-10_000_000_000L, 4_000_000_000_000L);
      Event e = new Event("e" + i, r.nextInt(10_000), 1, t, t, 0, 1, null);
      GenericRecord rec = GenericRecord.create(Tables.EVENT_SCHEMA);
      rec.setField("event_id", e.eventId());
      rec.setField("source_id", e.sourceId());
      rec.setField("category", 1);
      rec.setField("event_time", OffsetDateTime.ofInstant(Instant.ofEpochMilli(t), ZoneOffset.UTC));
      rec.setField("produce_time", OffsetDateTime.ofInstant(Instant.ofEpochMilli(t), ZoneOffset.UTC));
      rec.setField("value", 0L);
      rec.setField("schema_version", 1);
      key.partition(wrapper.wrap(rec));
      Tables.Partition p = Tables.partitionOf(e);
      assertEquals(p.hour(), ((Number) key.get(0, Integer.class)).longValue(), "hour for " + t);
      assertEquals(p.bucket(), key.get(1, Integer.class), "bucket for " + e.sourceId());
    }
  }
}
