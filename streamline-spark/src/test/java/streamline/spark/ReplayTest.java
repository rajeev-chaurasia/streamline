package streamline.spark;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.apache.spark.TaskContext;
import org.apache.spark.api.java.JavaPairRDD;
import org.apache.spark.api.java.JavaRDD;
import org.apache.spark.scheduler.SparkListener;
import org.apache.spark.scheduler.SparkListenerTaskEnd;
import org.apache.spark.sql.SparkSession;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.testcontainers.kafka.KafkaContainer;
import streamline.core.Aggregate;
import streamline.core.WindowKey;
import streamline.harness.Landing;
import streamline.lake.Lake;
import streamline.lake.TableReader;
import streamline.lake.Tables;
import streamline.load.Expectation;
import streamline.load.Generator;
import streamline.load.KafkaWriter;

class ReplayTest {
  static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.0");
  static final Generator.Config CFG = new Generator.Config(5, 4, 0.02, 0.01, 20_000, Long.MAX_VALUE);
  static Path dir;
  static Map<String, String> lake;
  static SparkSession spark;
  static OffsetRange range;
  static Expectation exp;

  @BeforeAll
  static void start() throws Exception {
    KAFKA.start();
    dir = Files.createTempDirectory("replay-test");
    lake = Map.of("uri", "jdbc:sqlite:" + dir.resolve("catalog.db"),
        "warehouse", dir.resolve("warehouse").toUri().toString());
    // Up to four attempts per task, so an injected executor failure is retried.
    spark = Replay.session(SparkSession.builder().master("local[2,4]").appName("test"), lake);
    KafkaWriter.createTopic(KAFKA.getBootstrapServers(), "events", 4, (short) 1);
    exp = KafkaWriter.fill(KAFKA.getBootstrapServers(), "events", CFG, 60_000, 1_700_000_000_000L, 400);
    KafkaWriter.writeOffsets(KAFKA.getBootstrapServers(), "events", dir.resolve("offsets.csv"));
    range = OffsetRange.read("events", dir.resolve("offsets.csv"));
  }

  @AfterAll
  static void stop() {
    spark.stop();
    KAFKA.stop();
  }

  private static Map<WindowKey, Aggregate> table(String ns) {
    try (JdbcCatalog c = Lake.catalog(lake)) {
      return TableReader.aggregates(c.loadTable(Tables.id(ns, Tables.AGG_BATCH)));
    }
  }

  @Test
  void replayGivesWhatTheGeneratorExpects() {
    Replay.Counts c = Replay.run(spark, KAFKA.getBootstrapServers(), range, lake, "clean");
    assertEquals(60_000, range.records());
    assertEquals(exp.records(), c.records());
    assertEquals(exp.duplicates(), c.duplicates());
    assertEquals(exp.late(), c.late());
    assertEquals(exp.ticks(), c.ticks());
    assertEquals(0, c.malformed());
    assertEquals(exp.windows(), table("clean"));
  }

  @Test
  void aRerunReplacesRatherThanAppends() {
    Replay.run(spark, KAFKA.getBootstrapServers(), range, lake, "rerun");
    Replay.run(spark, KAFKA.getBootstrapServers(), range, lake, "rerun");
    assertEquals(exp.windows(), table("rerun"));
  }

  /**
   * One task fails on its first attempt while reading, and another fails in
   * the write stage after its siblings may already have written files. Only
   * the files of successful attempts may reach the commit.
   */
  @Test
  void executorFailuresInReadAndWriteStagesLeaveExactResults() throws Exception {
    try (var c = Lake.catalog(lake)) {
      Tables.ensure(c, "faulty");
    }
    AtomicInteger failedTasks = new AtomicInteger();
    spark.sparkContext().addSparkListener(new SparkListener() {
      @Override
      public void onTaskEnd(SparkListenerTaskEnd end) {
        if (end.taskInfo().failed()) {
          failedTasks.incrementAndGet();
        }
      }
    });
    JavaRDD<byte[]> values = Replay.read(spark, KAFKA.getBootstrapServers(), range)
        .mapPartitionsWithIndex((i, it) -> {
          failFirstAttemptOf(i, 0);
          return it;
        }, false);
    Replay.Result r = Replay.compute(spark, values);
    JavaPairRDD<WindowKey, Aggregate> windows = r.windows().mapPartitionsWithIndex((i, it) -> {
      failFirstAttemptOf(i, 1);
      return it;
    }, true).mapToPair(t -> t);
    Replay.write(spark, "faulty", Tables.AGG_BATCH, windows);
    assertEquals(exp.records(), r.counts().records());
    assertEquals(exp.windows(), table("faulty"));
    long deadline = System.currentTimeMillis() + 10_000;
    while (failedTasks.get() < 2 && System.currentTimeMillis() < deadline) {
      Thread.onSpinWait();
    }
    assertTrue(failedTasks.get() >= 2, failedTasks.get() + " tasks failed; the injected failures did not land");

    // The landing check reads the same failures from Spark's REST API.
    String base = spark.sparkContext().uiWebUrl().get() + "/api/v1/applications/" + spark.sparkContext().applicationId();
    Map<String, Object> landed = Landing.spark(rest(base + "/allexecutors"), rest(base + "/stages"), 0);
    assertTrue(((Number) landed.get("failed_tasks")).longValue() >= 2, landed.toString());
  }

  private static JsonNode rest(String url) throws Exception {
    var response = java.net.http.HttpClient.newHttpClient().send(
        java.net.http.HttpRequest.newBuilder(java.net.URI.create(url)).build(),
        java.net.http.HttpResponse.BodyHandlers.ofString());
    assertEquals(200, response.statusCode(), url);
    return new ObjectMapper().readTree(response.body());
  }

  private static void failFirstAttemptOf(int partition, int target) {
    if (partition == target && TaskContext.get().attemptNumber() == 0) {
      throw new IllegalStateException("injected executor failure");
    }
  }

  /** The negative control's switch: without the shared dedup rule the replay must disagree. */
  @Test
  void withoutDedupTheReplayDisagrees() {
    Replay.Counts c = Replay.run(spark, KAFKA.getBootstrapServers(), range, lake, "nodedup", false);
    assertEquals(0, c.duplicates());
    assertTrue(!exp.windows().equals(table("nodedup")), "a replay that keeps resends cannot match");
  }
}
