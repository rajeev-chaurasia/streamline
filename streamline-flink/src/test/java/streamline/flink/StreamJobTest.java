package streamline.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.time.Duration;
import java.util.Map;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.TestStreamEnvironment;
import org.apache.iceberg.Table;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.AfterAll;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import streamline.core.Rules;
import streamline.harness.Landing;
import streamline.lake.Lake;
import streamline.lake.TableReader;
import streamline.lake.Tables;
import streamline.load.Expectation;
import streamline.load.Generator;
import streamline.load.KafkaWriter;

@Timeout(value = 5, unit = java.util.concurrent.TimeUnit.MINUTES)
class StreamJobTest {
  static final KafkaContainer KAFKA = new KafkaContainer("apache/kafka:4.1.0");
  static final Generator.Config CFG = new Generator.Config(3, 4, 0.02, 0.01, 20_000, Long.MAX_VALUE);

  @TempDir Path dir;
  MiniCluster cluster;
  Map<String, String> lake;

  @BeforeAll
  static void kafka() {
    KAFKA.start();
  }

  @AfterAll
  static void stopKafka() {
    KAFKA.stop();
  }

  @BeforeEach
  void start() throws Exception {
    cluster = new MiniCluster(new MiniClusterConfiguration.Builder()
        .setConfiguration(new Configuration())
        .setNumTaskManagers(2)
        .setNumSlotsPerTaskManager(1)
        .build());
    cluster.start();
    TestStreamEnvironment.setAsContext(cluster, 2);
    lake = Map.of("uri", "jdbc:sqlite:" + dir.resolve("catalog.db"),
        "warehouse", dir.resolve("warehouse").toUri().toString());
  }

  @AfterEach
  void stop() throws Exception {
    TestStreamEnvironment.unsetAsContext();
    cluster.close();
  }

  private StreamJob.Settings settings(String topic, long watermarkMs) {
    return new StreamJob.Settings(KAFKA.getBootstrapServers(), topic, topic, lake, topic, 500,
        dir.resolve("checkpoints").toUri().toString(), watermarkMs, true, 2);
  }

  private JobClient submit(StreamJob.Settings s) throws Exception {
    StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
    StreamJob.build(env, s);
    return env.executeAsync("test");
  }

  private void assertTablesMatch(String ns, Expectation exp) {
    try (JdbcCatalog c = Lake.catalog(lake)) {
      Table agg = c.loadTable(Tables.id(ns, Tables.AGG_STREAM));
      assertEquals(exp.windows(), TableReader.aggregates(agg));
      assertEquals(exp.records() - exp.duplicates() - exp.late() - exp.ticks(),
          TableReader.count(c.loadTable(Tables.id(ns, Tables.EVENTS))));
      assertEquals(exp.late(), TableReader.count(c.loadTable(Tables.id(ns, Tables.EVENTS_LATE))));
      assertEquals(0, TableReader.count(c.loadTable(Tables.id(ns, Tables.WATERMARK_LATE))));
    }
  }

  @Test
  void writesExactlyWhatTheGeneratorExpects() throws Exception {
    KafkaWriter.createTopic(KAFKA.getBootstrapServers(), "clean", 4, (short) 1);
    Expectation exp = KafkaWriter.fill(KAFKA.getBootstrapServers(), "clean", CFG, 40_000, 1_700_000_000_000L, 400);
    submit(settings("clean", Rules.LATENESS_MS)).getJobExecutionResult().get();
    assertTablesMatch("clean", exp);
  }

  /**
   * Each TaskManager holds one slot, so killing one always kills live tasks.
   * The kills come right after a commit, which puts them between that
   * checkpoint's commit and the next one. The restored job must still
   * commit every window exactly once, and the execution graph must show the
   * restarts, or the kills did not land and the test proves nothing.
   */
  @Test
  void survivesTaskManagerKillsWithoutLosingOrRepeatingAWindow() throws Exception {
    KafkaWriter.createTopic(KAFKA.getBootstrapServers(), "killed", 4, (short) 1);
    Expectation exp = KafkaWriter.fill(KAFKA.getBootstrapServers(), "killed", CFG, 600_000, 1_700_000_000_000L, 400);
    long injectedAt = System.currentTimeMillis();
    JobClient job = submit(settings("killed", Rules.LATENESS_MS));
    try (JdbcCatalog c = Lake.catalog(lake)) {
      Table events = c.loadTable(Tables.id("killed", Tables.EVENTS));
      for (int kill = 0; kill < 2; kill++) {
        long deadline = System.nanoTime() + Duration.ofMinutes(2).toNanos();
        int snapshotsBefore = snapshots(events);
        while (snapshots(events) == snapshotsBefore) {
          assertTrue(!job.getJobStatus().get().isTerminalState(), "job finished before kill " + kill + " could land");
          assertTrue(System.nanoTime() < deadline, "no commit to interrupt");
          Thread.sleep(20);
        }
        // Closed TaskManagers keep their index, so each kill takes the next
        // of the two originals, both of which hold a task.
        cluster.terminateTaskManager(kill).get();
        cluster.startTaskManager();
      }
    }
    job.getJobExecutionResult().get();
    int maxAttempt = 0;
    for (var v : cluster.getArchivedExecutionGraph(job.getJobID()).get().getAllExecutionVertices()) {
      maxAttempt = Math.max(maxAttempt, v.getCurrentExecutionAttempt().getAttemptNumber());
    }
    assertTrue(maxAttempt >= 2, "tasks restarted " + maxAttempt + " times; the kills did not land");
    assertTablesMatch("killed", exp);

    // The landing check reads Flink's own REST answers: both kills appear as
    // failures after the injection time, and none appear after the run.
    String base = cluster.getRestAddress().get() + "/jobs/" + job.getJobID();
    JsonNode exceptions = rest(base + "/exceptions?maxExceptions=50");
    JsonNode checkpoints = rest(base + "/checkpoints");
    Map<String, Object> landed = Landing.flink(exceptions, checkpoints, injectedAt);
    assertTrue(((Number) landed.get("restarts_after_injection")).longValue() >= 2, landed.toString());
    Map<String, Object> after = Landing.flink(exceptions, checkpoints, System.currentTimeMillis());
    assertEquals(0L, after.get("restarts_after_injection"), after.toString());
  }

  private static JsonNode rest(String url) throws Exception {
    var response = java.net.http.HttpClient.newHttpClient().send(
        java.net.http.HttpRequest.newBuilder(java.net.URI.create(url)).build(),
        java.net.http.HttpResponse.BodyHandlers.ofString());
    assertEquals(200, response.statusCode(), url);
    return new ObjectMapper().readTree(response.body());
  }

  private static int snapshots(Table t) {
    t.refresh();
    int n = 0;
    for (var ignored : t.snapshots()) {
      n++;
    }
    return n;
  }
}
