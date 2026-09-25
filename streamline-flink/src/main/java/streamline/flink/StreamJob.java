package streamline.flink;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import java.util.Set;
import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.functions.AggregateFunction;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.configuration.CheckpointingOptions;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.core.execution.CheckpointingMode;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.datastream.SingleOutputStreamOperator;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.ProcessFunction;
import org.apache.flink.streaming.api.functions.windowing.ProcessWindowFunction;
import org.apache.flink.streaming.api.windowing.assigners.TumblingEventTimeWindows;
import org.apache.flink.streaming.api.windowing.windows.TimeWindow;
import org.apache.flink.table.data.RowData;
import org.apache.flink.util.Collector;
import org.apache.flink.util.OutputTag;
import org.apache.flink.configuration.Configuration;
import org.apache.iceberg.DistributionMode;
import org.apache.iceberg.Schema;
import org.apache.iceberg.flink.CatalogLoader;
import org.apache.iceberg.flink.FlinkSchemaUtil;
import org.apache.iceberg.flink.TableLoader;
import org.apache.iceberg.flink.sink.FlinkSink;
import org.apache.iceberg.flink.util.FlinkCompatibilityUtil;
import org.apache.iceberg.jdbc.JdbcCatalog;
import streamline.core.Aggregate;
import streamline.core.Args;
import streamline.core.Event;
import streamline.core.Rules;
import streamline.core.WindowKey;
import streamline.lake.Lake;
import streamline.lake.Tables;

/**
 * Kafka to Iceberg through the shared rules. Iceberg commits happen only
 * when a checkpoint completes and the Kafka offsets live in that same
 * checkpoint, so a restore neither loses nor repeats a commit.
 */
public final class StreamJob {
  static final OutputTag<Event> LATE = new OutputTag<>("late", TypeInformation.of(Event.class));
  static final OutputTag<Event> WATERMARK_LATE = new OutputTag<>("watermark-late", TypeInformation.of(Event.class));

  public record Settings(
      String bootstrap, String topic, String group, Map<String, String> lake, String namespace,
      long checkpointMs, String checkpointDir, long watermarkMs, boolean bounded, int parallelism) {}

  private StreamJob() {}

  public static void main(String[] argv) throws Exception {
    Args a = Args.parse(argv, Set.of("bootstrap", "topic", "group", "lake", "namespace",
        "checkpoint-ms", "checkpoint-dir", "watermark-ms", "bounded", "parallelism"));
    Settings s = new Settings(a.get("bootstrap"), a.get("topic"), a.get("group", "streamline"),
        Lake.load(Path.of(a.get("lake"))), a.get("namespace"),
        a.getLong("checkpoint-ms", 2_000), a.get("checkpoint-dir"), a.getLong("watermark-ms", Rules.LATENESS_MS),
        Boolean.parseBoolean(a.get("bounded", "false")), (int) a.getLong("parallelism", 2));
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    build(env, s);
    env.execute("streamline-" + s.namespace());
  }

  public static void build(StreamExecutionEnvironment env, Settings s) {
    Schema eventSchema;
    try (JdbcCatalog c = Lake.catalog(s.lake())) {
      Tables.ensure(c, s.namespace());
      eventSchema = c.loadTable(Tables.id(s.namespace(), Tables.EVENTS)).schema();
    }
    boolean withUnit = eventSchema.findField(Tables.UNIT) != null;
    env.setParallelism(s.parallelism());
    // No function here changes a record after emitting it, so chained
    // operators can hand records on without the defensive copy.
    env.getConfig().enableObjectReuse();
    env.enableCheckpointing(s.checkpointMs(), CheckpointingMode.EXACTLY_ONCE);
    // Dedup state holds every id seen within the horizon, megabytes even in
    // tests, which the JobManager's in-memory checkpoint storage refuses.
    Configuration conf = new Configuration();
    conf.set(CheckpointingOptions.CHECKPOINT_STORAGE, "filesystem");
    conf.set(CheckpointingOptions.CHECKPOINTS_DIRECTORY, s.checkpointDir());
    env.configure(conf);

    var source = KafkaSource.<Event>builder()
        .setBootstrapServers(s.bootstrap())
        .setTopics(s.topic())
        .setGroupId(s.group())
        .setStartingOffsets(OffsetsInitializer.earliest())
        .setDeserializer(new EventDeserializer());
    if (s.bounded()) {
      source.setBounded(OffsetsInitializer.latest());
    }

    // Watermarks are generated per Kafka partition, where one producer
    // writes produce times in order; that is what bounds how far behind
    // the watermark an on-time event can be (docs/adr/0001).
    WatermarkStrategy<Event> watermarks = WatermarkStrategy
        .<Event>forBoundedOutOfOrderness(Duration.ofMillis(s.watermarkMs()))
        .withTimestampAssigner((e, ts) -> e.eventTimeMs());

    SingleOutputStreamOperator<Event> split = env
        .fromSource(source.build(), watermarks, "kafka").uid("kafka")
        .filter(e -> !e.isTick()).name("drop-ticks").uid("drop-ticks")
        .keyBy(Event::eventId)
        .process(new Dedup()).name("dedup").uid("dedup")
        .process(new ProcessFunction<Event, Event>() {
          private static final long serialVersionUID = 1L;

          @Override
          public void processElement(Event e, Context ctx, Collector<Event> out) {
            if (Rules.isLate(e)) {
              ctx.output(LATE, e);
            } else {
              out.collect(e);
            }
          }
        }).name("lateness").uid("lateness");

    SingleOutputStreamOperator<RowData> windows = split
        .keyBy(Event::category)
        .window(TumblingEventTimeWindows.of(Duration.ofMillis(Rules.WINDOW_MS)))
        .sideOutputLateData(WATERMARK_LATE)
        .aggregate(new Accumulate(), new Emit(),
            TypeInformation.of(Aggregate.class), TypeInformation.of(Aggregate.class), rowType(Tables.AGG_SCHEMA))
        .name("windows").uid("windows");

    // Every stateful operator has a fixed uid so a savepoint taken before a
    // schema change restores into the job started after it.
    // The events table takes the full rate, and a shuffle by partition
    // before its writers would be a third full-rate shuffle bought only for
    // fewer files; each writer keeps what it has and compaction merges them.
    sink(s, Tables.EVENTS, toRows(split, eventSchema, withUnit, "events-rows"), "events", DistributionMode.NONE);
    sink(s, Tables.EVENTS_LATE, toRows(split.getSideOutput(LATE), eventSchema, withUnit, "late-rows"), "events-late",
        DistributionMode.HASH);
    sink(s, Tables.WATERMARK_LATE, toRows(windows.getSideOutput(WATERMARK_LATE), eventSchema, withUnit,
        "watermark-late-rows"), "watermark-late", DistributionMode.HASH);
    sink(s, Tables.AGG_STREAM, windows, "aggregates", DistributionMode.HASH);
  }

  private static TypeInformation<RowData> rowType(Schema schema) {
    return FlinkCompatibilityUtil.toTypeInfo(FlinkSchemaUtil.convert(schema));
  }

  private static DataStream<RowData> toRows(DataStream<Event> events, Schema schema, boolean withUnit, String uid) {
    return events.map(e -> Rows.event(e, withUnit), rowType(schema)).uid(uid);
  }

  private static void sink(Settings s, String table, DataStream<RowData> rows, String name, DistributionMode mode) {
    TableLoader loader = TableLoader.fromCatalog(
        CatalogLoader.custom(Lake.CATALOG_NAME, s.lake(), new org.apache.hadoop.conf.Configuration(), JdbcCatalog.class.getName()),
        Tables.id(s.namespace(), table));
    FlinkSink.forRowData(rows)
        .tableLoader(loader)
        .distributionMode(mode)
        .uidPrefix(name)
        .append();
  }

  static final class Accumulate implements AggregateFunction<Event, Aggregate, Aggregate> {
    private static final long serialVersionUID = 1L;

    @Override
    public Aggregate createAccumulator() {
      return Aggregate.EMPTY;
    }

    @Override
    public Aggregate add(Event e, Aggregate acc) {
      return acc.add(e);
    }

    @Override
    public Aggregate getResult(Aggregate acc) {
      return acc;
    }

    @Override
    public Aggregate merge(Aggregate a, Aggregate b) {
      return a.merge(b);
    }
  }

  static final class Emit extends ProcessWindowFunction<Aggregate, RowData, Integer, TimeWindow> {
    private static final long serialVersionUID = 1L;

    @Override
    public void process(Integer category, Context ctx, Iterable<Aggregate> in, Collector<RowData> out) {
      for (Aggregate a : in) {
        out.collect(Rows.aggregate(new WindowKey(category, ctx.window().getStart()), a));
      }
    }
  }
}
