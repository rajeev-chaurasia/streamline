package streamline.spark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Map;
import java.util.Set;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.functions;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.storage.StorageLevel;
import scala.Tuple2;
import streamline.core.Aggregate;
import streamline.core.Args;
import streamline.core.Event;
import streamline.core.EventCodec;
import streamline.core.Rules;
import streamline.core.WindowKey;
import streamline.lake.Lake;
import streamline.lake.Tables;

/**
 * Reads a recorded Kafka offset range and applies the shared rules in the
 * order the stream applies them: decode, skip ticks, keep one copy per id,
 * divert late events, aggregate per window. Partial aggregates merge across
 * executors through the same {@link Aggregate#merge} the stream uses.
 */
public final class Replay {
  static final StructType AGG_ROW = new StructType()
      .add("category", DataTypes.IntegerType, false)
      .add("window_start", DataTypes.TimestampType, false)
      .add("event_count", DataTypes.LongType, false)
      .add("value_sum", DataTypes.LongType, false)
      .add("value_min", DataTypes.LongType, false)
      .add("value_max", DataTypes.LongType, false)
      .add("v2_count", DataTypes.LongType, false);

  public record Counts(long records, long malformed, long ticks, long duplicates, long late, long onTime, long windows) {
    String json() {
      return String.format("{\"records\": %d, \"malformed\": %d, \"ticks\": %d, \"duplicates\": %d, "
          + "\"late\": %d, \"on_time\": %d, \"windows\": %d}%n",
          records, malformed, ticks, duplicates, late, onTime, windows);
    }
  }

  public record Result(JavaPairRDD<WindowKey, Aggregate> windows, Counts counts) {}

  private Replay() {}

  public static void main(String[] argv) {
    Args a = Args.parse(argv, Set.of("bootstrap", "topic", "offsets", "lake", "namespace", "report", "dedup"));
    String dedup = a.get("dedup", "on");
    if (!dedup.equals("on") && !dedup.equals("off")) {
      throw new IllegalArgumentException("--dedup is on or off");
    }
    Map<String, String> lake = Lake.load(Path.of(a.get("lake")));
    String ns = a.get("namespace");
    OffsetRange range = OffsetRange.read(a.get("topic"), Path.of(a.get("offsets")));
    Path report = Path.of(a.get("report"));
    SparkSession spark = session(SparkSession.builder().appName("streamline-replay-" + ns), lake);
    Counts c = run(spark, a.get("bootstrap"), range, lake, ns, dedup.equals("on"));
    try {
      Files.writeString(report, c.json());
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    spark.stop();
  }

  /** Points Spark's {@code lake} catalog at the same Iceberg catalog the stream writes. */
  public static SparkSession session(SparkSession.Builder b, Map<String, String> lake) {
    b.config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.catalog-impl", "org.apache.iceberg.jdbc.JdbcCatalog")
        // The stream commits every few seconds; a cached table would hand
        // this session a snapshot from before the commits it must see.
        .config("spark.sql.catalog.lake.cache-enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.datetime.java8API.enabled", "true");
    lake.forEach((k, v) -> b.config("spark.sql.catalog.lake." + k, v));
    return b.getOrCreate();
  }

  public static Counts run(SparkSession spark, String bootstrap, OffsetRange range, Map<String, String> lake, String ns) {
    return run(spark, bootstrap, range, lake, ns, true);
  }

  /**
   * {@code dedup} exists for one negative control: a replay that skips the
   * shared dedup rule must disagree with the stream, or the parity check
   * proves nothing.
   */
  public static Counts run(SparkSession spark, String bootstrap, OffsetRange range, Map<String, String> lake, String ns,
      boolean dedup) {
    try (var c = Lake.catalog(lake)) {
      Tables.ensure(c, ns);
    }
    Result r = compute(spark, read(spark, bootstrap, range), dedup);
    write(spark, ns, Tables.AGG_BATCH, r.windows());
    if (r.counts().records() != range.records()) {
      throw new IllegalStateException("read " + r.counts().records() + " records from a range of " + range.records());
    }
    return r.counts();
  }

  public static JavaRDD<byte[]> read(SparkSession spark, String bootstrap, OffsetRange range) {
    Dataset<Row> raw = spark.read().format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", range.topic())
        .option("startingOffsets", range.startJson())
        .option("endingOffsets", range.endJson())
        .option("failOnDataLoss", "true")
        .load();
    return raw.select("value").javaRDD().map(row -> (byte[]) row.get(0));
  }

  public static Result compute(SparkSession spark, JavaRDD<byte[]> values) {
    return compute(spark, values, true);
  }

  public static Result compute(SparkSession spark, JavaRDD<byte[]> values, boolean dedup) {
    // Counts come from actions, never accumulators in transformations,
    // which a retried executor task would apply twice.
    JavaRDD<Event> parsed = values.map(Replay::decodeOrNull).persist(StorageLevel.MEMORY_AND_DISK());
    Map<Integer, Long> kinds = parsed.map(e -> e == null ? 0 : e.isTick() ? 1 : 2).countByValue();
    long total = kinds.values().stream().mapToLong(Long::longValue).sum();
    // Copies of an id carry identical bytes, so which copy survives does not matter.
    JavaRDD<Event> events = parsed.filter(e -> e != null && !e.isTick());
    JavaRDD<Event> unique = (dedup
        ? events.mapToPair(e -> new Tuple2<>(Rules.dedupKey(e), e)).reduceByKey((x, y) -> x).values()
        : events)
        .persist(StorageLevel.MEMORY_AND_DISK());
    long uniqueCount = unique.count();
    long late = unique.filter(Rules::isLate).count();
    JavaPairRDD<WindowKey, Aggregate> windows = unique.filter(e -> !Rules.isLate(e))
        .mapToPair(e -> new Tuple2<>(Rules.windowOf(e), Aggregate.of(e)))
        .reduceByKey(Aggregate::merge)
        .cache();
    long windowCount = windows.count();
    long malformed = kinds.getOrDefault(0, 0L);
    long ticks = kinds.getOrDefault(1, 0L);
    long decoded = kinds.getOrDefault(2, 0L);
    return new Result(windows, new Counts(total, malformed, ticks, decoded - uniqueCount, late,
        uniqueCount - late, windowCount));
  }

  static Event decodeOrNull(byte[] v) {
    try {
      return EventCodec.decode(v);
    } catch (EventCodec.MalformedEventException e) {
      return null;
    }
  }

  /** Replaces the table's contents in one Iceberg commit, so a rerun never doubles rows. */
  public static void write(SparkSession spark, String ns, String table, JavaPairRDD<WindowKey, Aggregate> windows) {
    JavaRDD<Row> rows = windows.map(t -> RowFactory.create(t._1().category(),
        Instant.ofEpochMilli(t._1().windowStartMs()),
        t._2().count(), t._2().sum(), t._2().min(), t._2().max(), t._2().v2Count()));
    Dataset<Row> df = spark.createDataFrame(rows, AGG_ROW);
    try {
      df.writeTo("lake." + ns + "." + table).overwrite(functions.lit(true));
    } catch (Exception e) {
      throw new IllegalStateException("write to " + table + " failed", e);
    }
  }
}
