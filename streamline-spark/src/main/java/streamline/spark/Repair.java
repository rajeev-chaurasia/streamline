package streamline.spark;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import java.util.TreeSet;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;
import streamline.core.Aggregate;
import streamline.core.Args;
import streamline.core.Event;
import streamline.core.Rules;
import streamline.core.WindowKey;
import streamline.lake.Lake;
import streamline.lake.Tables;

/**
 * Rewrites the hours a validation report flags, from the run's recorded
 * Kafka range, through the shared rules. Each table's flagged hours are
 * replaced in one Iceberg commit, so a repair either lands whole or not at
 * all, and hours nobody flagged are never touched.
 */
public final class Repair {
  static final StructType EVENT_ROW = new StructType()
      .add("event_id", DataTypes.StringType, false)
      .add("source_id", DataTypes.IntegerType, false)
      .add("category", DataTypes.IntegerType, false)
      .add("event_time", DataTypes.TimestampType, false)
      .add("produce_time", DataTypes.TimestampType, false)
      .add("value", DataTypes.LongType, false)
      .add("schema_version", DataTypes.IntegerType, false);

  /** Hours to rewrite per table, read from a validation report. */
  public record Plan(Set<Long> events, Set<Long> aggStream, Set<Long> aggBatch) {
    boolean empty() {
      return events.isEmpty() && aggStream.isEmpty() && aggBatch.isEmpty();
    }

    String json() {
      return String.format("{\"events_hours\": %s, \"agg_stream_hours\": %s, \"agg_batch_hours\": %s}%n",
          events, aggStream, aggBatch);
    }
  }

  private Repair() {}

  public static void main(String[] argv) throws IOException {
    Args a = Args.parse(argv, Set.of("bootstrap", "topic", "offsets", "lake", "namespace", "report", "out"));
    Map<String, String> lake = Lake.load(Path.of(a.get("lake")));
    OffsetRange range = OffsetRange.read(a.get("topic"), Path.of(a.get("offsets")));
    Plan plan = plan(new ObjectMapper().readTree(Path.of(a.get("report")).toFile()));
    SparkSession spark = Replay.session(SparkSession.builder().appName("streamline-repair"), lake);
    run(spark, a.get("bootstrap"), range, lake, a.get("namespace"), plan);
    Files.writeString(Path.of(a.get("out")), plan.json());
    spark.stop();
  }

  /**
   * A window wrong in the stream's or replay's table flags that table's
   * hour. A window the SQL recomputation disagrees on means the raw events
   * are wrong, which flags that hour of the events table. Missing
   * partitions flag their own table and hour.
   */
  public static Plan plan(JsonNode report) {
    Set<Long> events = new TreeSet<>();
    Set<Long> stream = new TreeSet<>();
    Set<Long> batch = new TreeSet<>();
    for (JsonNode w : report.path("windows")) {
      long hour = Math.floorDiv(w.get("window_start_ms").asLong(), 3_600_000L);
      if (!w.get("stream_ok").asBoolean()) {
        stream.add(hour);
      }
      if (!w.get("batch_ok").asBoolean()) {
        batch.add(hour);
      }
      if (!w.get("sql_ok").asBoolean()) {
        events.add(hour);
      }
    }
    for (JsonNode p : report.path("partitions")) {
      long hour = p.get("hour").asLong();
      switch (p.get("table_name").asText()) {
        case Tables.EVENTS -> events.add(hour);
        case Tables.AGG_STREAM -> stream.add(hour);
        case Tables.AGG_BATCH -> batch.add(hour);
        default -> throw new IllegalArgumentException("unknown table in report: " + p);
      }
    }
    return new Plan(events, stream, batch);
  }

  public static void run(SparkSession spark, String bootstrap, OffsetRange range, Map<String, String> lake, String ns,
      Plan plan) {
    if (plan.empty()) {
      return;
    }
    JavaRDD<Event> unique = Replay.read(spark, bootstrap, range)
        .map(Replay::decodeOrNull)
        .filter(e -> e != null && !e.isTick())
        .mapToPair(e -> new Tuple2<>(Rules.dedupKey(e), e))
        .reduceByKey((x, y) -> x)
        .values()
        .filter(e -> !Rules.isLate(e))
        .persist(StorageLevel.MEMORY_AND_DISK());
    if (!plan.events().isEmpty()) {
      Set<Long> hours = plan.events();
      boolean withUnit;
      try (var c = Lake.catalog(lake)) {
        withUnit = Tables.hasUnit(c, ns);
      }
      JavaRDD<Row> rows = unique.filter(e -> hours.contains(Math.floorDiv(e.eventTimeMs(), 3_600_000L)))
          .map(e -> withUnit
              ? RowFactory.create(e.eventId(), e.sourceId(), e.category(), Instant.ofEpochMilli(e.eventTimeMs()),
                  Instant.ofEpochMilli(e.produceTimeMs()), e.value(), e.schemaVersion(), e.unit())
              : RowFactory.create(e.eventId(), e.sourceId(), e.category(), Instant.ofEpochMilli(e.eventTimeMs()),
                  Instant.ofEpochMilli(e.produceTimeMs()), e.value(), e.schemaVersion()));
      overwrite(spark.createDataFrame(rows, withUnit ? EVENT_ROW.add(Tables.UNIT, DataTypes.StringType, true) : EVENT_ROW),
          ns, Tables.EVENTS);
    }
    JavaPairRDD<WindowKey, Aggregate> windows = unique
        .mapToPair(e -> new Tuple2<>(Rules.windowOf(e), Aggregate.of(e)))
        .reduceByKey(Aggregate::merge);
    if (!plan.aggStream().isEmpty()) {
      overwrite(aggregates(spark, windows, plan.aggStream()), ns, Tables.AGG_STREAM);
    }
    if (!plan.aggBatch().isEmpty()) {
      overwrite(aggregates(spark, windows, plan.aggBatch()), ns, Tables.AGG_BATCH);
    }
  }

  private static Dataset<Row> aggregates(SparkSession spark, JavaPairRDD<WindowKey, Aggregate> windows, Set<Long> hours) {
    JavaRDD<Row> rows = windows.filter(t -> hours.contains(Math.floorDiv(t._1().windowStartMs(), 3_600_000L)))
        .map(t -> RowFactory.create(t._1().category(), Instant.ofEpochMilli(t._1().windowStartMs()),
            t._2().count(), t._2().sum(), t._2().min(), t._2().max(), t._2().v2Count()));
    return spark.createDataFrame(rows, Replay.AGG_ROW);
  }

  /** Replaces exactly the partitions the new rows fall in, in one commit. */
  private static void overwrite(Dataset<Row> df, String ns, String table) {
    try {
      df.writeTo("lake." + ns + "." + table).overwritePartitions();
    } catch (Exception e) {
      throw new IllegalStateException("repair of " + table + " failed", e);
    }
  }
}
