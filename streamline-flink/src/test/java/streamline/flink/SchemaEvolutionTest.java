package streamline.flink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import org.apache.flink.configuration.Configuration;
import org.apache.flink.configuration.StateRecoveryOptions;
import org.apache.flink.core.execution.JobClient;
import org.apache.flink.core.execution.SavepointFormatType;
import org.apache.flink.runtime.minicluster.MiniCluster;
import org.apache.flink.runtime.minicluster.MiniClusterConfiguration;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.util.TestStreamEnvironment;
import org.apache.iceberg.data.IcebergGenerics;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import streamline.lake.Lake;
import streamline.lake.TableReader;
import streamline.lake.Tables;
import streamline.load.Expectation;
import streamline.load.Generator;
import streamline.load.KafkaWriter;

/**
 * The operational path for an additive change: stop the stream with a
 * savepoint, add the column, start the new job from the savepoint while
 * producers switch to version 2. Nothing may be lost or repeated across the
 * switch, old rows read the new column as null, and new rows carry it.
 */
@Timeout(value = 5, unit = java.util.concurrent.TimeUnit.MINUTES)
class SchemaEvolutionTest {
  @TempDir Path dir;

  @Test
  void resumesFromASavepointAcrossAnAddedColumn() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0")) {
      kafka.start();
      String bootstrap = kafka.getBootstrapServers();
      Map<String, String> lake = Map.of("uri", "jdbc:sqlite:" + dir.resolve("catalog.db"),
          "warehouse", dir.resolve("warehouse").toUri().toString());
      KafkaWriter.createTopic(bootstrap, "evolve", 2, (short) 1);
      long start = 1_700_000_000_000L;
      Expectation exp = KafkaWriter.fill(bootstrap, "evolve",
          new Generator.Config(1, 2, 0.02, 0.01, 20_000, Long.MAX_VALUE), 20_000, start, 200);

      MiniCluster cluster = new MiniCluster(new MiniClusterConfiguration.Builder()
          .setConfiguration(new Configuration()).setNumTaskManagers(1).setNumSlotsPerTaskManager(2).build());
      cluster.start();
      try {
        TestStreamEnvironment.setAsContext(cluster, 2);
        StreamJob.Settings unbounded = new StreamJob.Settings(bootstrap, "evolve", "evolve", lake, "evolve", 500,
            dir.resolve("checkpoints").toUri().toString(), 30_000, false, 2);
        StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        StreamJob.build(env, unbounded);
        JobClient first = env.executeAsync("v1");
        waitForWindows(lake, exp.windows().size());
        String savepoint = first.stopWithSavepoint(false, dir.resolve("savepoints").toUri().toString(),
            SavepointFormatType.CANONICAL).get();
        TestStreamEnvironment.unsetAsContext();

        try (JdbcCatalog c = Lake.catalog(lake)) {
          Tables.evolve(c, "evolve");
        }
        // Version 2 traffic starts after the version 1 ticks, as it would
        // after a rollout, so no window spans the switch.
        Expectation v2 = KafkaWriter.fill(bootstrap, "evolve",
            new Generator.Config(2, 2, 0.02, 0.01, 20_000, 0), 20_000, start + 300_000, 200);
        exp.merge(v2);

        TestStreamEnvironment.setAsContext(cluster, 2);
        StreamExecutionEnvironment env2 = StreamExecutionEnvironment.getExecutionEnvironment();
        Configuration restore = new Configuration();
        restore.set(StateRecoveryOptions.SAVEPOINT_PATH, savepoint);
        env2.configure(restore);
        // Unbounded as on a cluster: splits restored from the savepoint keep
        // the first job's open-ended stop offset, so a bounded restart would
        // never end.
        StreamJob.build(env2, unbounded);
        JobClient second = env2.executeAsync("v2");
        waitForWindows(lake, exp.windows().size());
        second.cancel().get();
      } finally {
        TestStreamEnvironment.unsetAsContext();
        cluster.close();
      }

      try (JdbcCatalog c = Lake.catalog(lake)) {
        assertEquals(exp.windows(), TableReader.aggregates(c.loadTable(Tables.id("evolve", Tables.AGG_STREAM))));
        Map<Integer, Long> unitsByVersion = new HashMap<>();
        Map<Integer, Long> rowsByVersion = new HashMap<>();
        try (var rows = IcebergGenerics.read(c.loadTable(Tables.id("evolve", Tables.EVENTS))).build()) {
          for (Record r : rows) {
            int v = (Integer) r.getField("schema_version");
            rowsByVersion.merge(v, 1L, Long::sum);
            if (r.getField(Tables.UNIT) != null) {
              unitsByVersion.merge(v, 1L, Long::sum);
            }
          }
        }
        assertEquals(exp.records() - exp.duplicates() - exp.late() - exp.ticks(),
            rowsByVersion.values().stream().mapToLong(Long::longValue).sum());
        assertEquals(null, unitsByVersion.get(1), "version 1 rows must read the new column as null");
        assertEquals(rowsByVersion.get(2), unitsByVersion.get(2), "every version 2 row carries its unit");
        assertEquals(0, TableReader.count(c.loadTable(Tables.id("evolve", Tables.WATERMARK_LATE))));
      }
    }
  }

  private static void waitForWindows(Map<String, String> lake, int windows) throws InterruptedException {
    try (JdbcCatalog c = Lake.catalog(lake)) {
      var agg = c.loadTable(Tables.id("evolve", Tables.AGG_STREAM));
      long deadline = System.currentTimeMillis() + 120_000;
      while (TableReader.aggregates(agg).size() < windows) {
        assertTrue(System.currentTimeMillis() < deadline, "only some windows committed");
        Thread.sleep(200);
      }
    }
  }
}
