package streamline.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import streamline.core.Rules;
import streamline.lake.Lake;
import streamline.lake.Tables;
import streamline.load.Generator;
import streamline.load.Outgoing;

class CompactTest {
  static Map<String, String> lake;
  static SparkSession spark;

  @BeforeAll
  static void start() throws Exception {
    Path dir = Files.createTempDirectory("compact-test");
    lake = Map.of("uri", "jdbc:sqlite:" + dir.resolve("catalog.db"),
        "warehouse", dir.resolve("warehouse").toUri().toString());
    spark = Replay.session(SparkSession.builder().master("local[2]").appName("compact"), lake);
  }

  @AfterAll
  static void stop() {
    spark.stop();
  }

  private static List<Row> windows(String ns) {
    return spark.sql("SELECT category, date_trunc('MINUTE', event_time) w, count(*), sum(value), min(value), "
        + "max(value), count_if(schema_version >= 2) FROM lake." + ns + ".events GROUP BY 1, 2 ORDER BY 1, 2")
        .collectAsList();
  }

  /** Many small appends, as a stream checkpointing every few seconds leaves them. */
  @Test
  void rewritesSmallFilesWithoutChangingAnyAggregate() throws Exception {
    try (var c = Lake.catalog(lake)) {
      Tables.ensure(c, "small");
    }
    Generator g = new Generator(new Generator.Config(4, 1, 0.0, 0.0, 20_000, Long.MAX_VALUE), 0, 4_001);
    for (int commit = 0; commit < 20; commit++) {
      List<Row> rows = new ArrayList<>();
      for (int i = 0; i < 200; i++) {
        Outgoing o = g.next(1_700_000_000_000L + (commit * 200L + i) * 50);
        var e = o.event();
        if (!Rules.isLate(e)) {
          rows.add(RowFactory.create(e.eventId(), e.sourceId(), e.category(), Instant.ofEpochMilli(e.eventTimeMs()),
              Instant.ofEpochMilli(e.produceTimeMs()), e.value(), e.schemaVersion()));
        }
      }
      spark.createDataFrame(rows, Repair.EVENT_ROW).writeTo("lake.small.events").append();
    }
    List<Row> before = windows("small");

    Map<String, Object> r = Compact.run(spark, lake, "small");

    @SuppressWarnings("unchecked")
    Map<String, Long> events = (Map<String, Long>) r.get(Tables.EVENTS);
    long partitions = spark.sql("SELECT DISTINCT partition FROM lake.small.events.files").count();
    assertEquals(partitions, events.get("files_after"), "each partition ends as one file: " + r);
    assertTrue(events.get("files_before") >= 10 * partitions, r.toString());
    assertEquals(before, windows("small"));
  }
}
