package streamline.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import streamline.core.Aggregate;
import streamline.core.WindowKey;
import streamline.harness.Visibility;
import streamline.lake.Lake;
import streamline.lake.TableReader;
import streamline.lake.Tables;
import streamline.load.Drive;
import streamline.load.Generator;
import streamline.load.KafkaWriter;
import streamline.load.Probe;

/**
 * A miniature of the measured run: the paced driver against a live stream.
 * Every record is acknowledged, the lag drains to zero, every marker becomes
 * visible after it was produced, and the stream's windows match what the
 * driver says it sent.
 */
class DriveTest {
  @TempDir Path dir;

  @Test
  void pacedLoadIsFullyAccountedFor() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0")) {
      kafka.start();
      String bootstrap = kafka.getBootstrapServers();
      Path lakeFile = dir.resolve("lake.properties");
      Files.writeString(lakeFile, "uri=jdbc:sqlite:" + dir.resolve("catalog.db") + "\n"
          + "warehouse=" + dir.resolve("warehouse").toUri() + "\n");
      Map<String, String> lake = Lake.load(lakeFile);
      try (JdbcCatalog c = Lake.catalog(lake)) {
        Tables.ensure(c, "drive");
      }
      KafkaWriter.createTopic(bootstrap, "drive", 4, (short) 1);
      Process flink = Jobs.startFlink(dir.resolve("flink.log"), "--bootstrap", bootstrap, "--topic", "drive",
          "--group", "drive", "--lake", lakeFile.toString(), "--namespace", "drive",
          "--checkpoint-dir", dir.resolve("checkpoints").toUri().toString(), "--checkpoint-ms", "1000");
      Path out = dir.resolve("out");
      try (JdbcCatalog c = Lake.catalog(lake)) {
        Thread.sleep(10_000);
        assertTrue(flink.isAlive(), "the stream did not start; see flink.log");
        Drive.run(bootstrap, "drive", new Generator.Config(31, 4, 0.01, 0.002, 20_000, Long.MAX_VALUE), 16_000, 2_000,
            new Probe(c.loadTable(Tables.id("drive", Tables.EVENTS))),
            new Drive.LagSampler(bootstrap, "drive", "drive", Long.MAX_VALUE, 60), out, 120);
      } finally {
        flink.destroy();
        flink.waitFor();
      }

      long sent = 0;
      long acked = 0;
      List<String> seconds = Files.readAllLines(out.resolve("producer_seconds.csv"));
      for (String line : seconds.subList(1, seconds.size())) {
        String[] f = line.split(",");
        sent += Long.parseLong(f[1]);
        acked += Long.parseLong(f[2]);
      }
      assertEquals(16_000, sent);
      assertEquals(16_000, acked);
      List<String> lag = Files.readAllLines(out.resolve("lag.csv"));
      assertTrue(lag.get(lag.size() - 1).endsWith(",0"), "lag never drained: " + lag.get(lag.size() - 1));
      List<String> probe = Files.readAllLines(out.resolve("probe.csv"));
      assertTrue(probe.size() > 5, "about one marker per second");
      for (String line : probe.subList(1, probe.size())) {
        String[] f = line.split(",", -1);
        assertFalse(f[2].isEmpty(), "marker never seen: " + line);
        assertTrue(Long.parseLong(f[2]) >= Long.parseLong(f[1]), line);
      }
      Map<WindowKey, Aggregate> expected = new TreeMap<>();
      List<String> rows = Files.readAllLines(out.resolve("expected_aggs.csv"));
      for (String line : rows.subList(1, rows.size())) {
        long[] f = Arrays.stream(line.split(",")).mapToLong(Long::parseLong).toArray();
        expected.put(new WindowKey((int) f[0], f[1]), new Aggregate(f[2], f[3], f[4], f[5], f[6]));
      }
      try (JdbcCatalog c = Lake.catalog(lake)) {
        assertEquals(expected, TableReader.aggregates(c.loadTable(Tables.id("drive", Tables.AGG_STREAM))));
        var events = c.loadTable(Tables.id("drive", Tables.EVENTS));
        assertEquals(TableReader.count(events), Visibility.extract(events, out));
      }
      // Every row became visible after it was produced, and each marker was
      // seen no earlier than the commit of the snapshot it was found in.
      Map<String, Long> committedAt = new java.util.HashMap<>();
      List<String> snaps = Files.readAllLines(out.resolve("snapshots.csv"));
      for (String line : snaps.subList(1, snaps.size())) {
        String[] f = line.split(",", -1);
        committedAt.put(f[0], Long.parseLong(f[2]));
      }
      try (var in = new java.io.BufferedReader(new java.io.InputStreamReader(
          new java.util.zip.GZIPInputStream(Files.newInputStream(out.resolve("visibility.csv.gz")))))) {
        in.readLine();
        for (String line = in.readLine(); line != null; line = in.readLine()) {
          String[] f = line.split(",");
          assertTrue(committedAt.get(f[0]) >= Long.parseLong(f[1]), line);
        }
      }
      for (String line : probe.subList(1, probe.size())) {
        String[] f = line.split(",", -1);
        assertTrue(Long.parseLong(f[2]) >= committedAt.get(f[3]), line);
      }
    }
  }

  /**
   * The stream has to be running before the first record is sent, so the
   * topic is created on its own beforehand and the driver only checks it.
   */
  @Test
  void driverRequiresTheTopicCreatedBeforeIt() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0")) {
      kafka.start();
      String bootstrap = kafka.getBootstrapServers();
      IllegalStateException missing = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
          () -> KafkaWriter.requireTopic(bootstrap, "absent", 4));
      assertTrue(missing.getMessage().contains("does not exist"), missing.getMessage());
      streamline.load.Topic.main(new String[] {"--bootstrap", bootstrap, "--topic", "made", "--partitions", "4",
          "--replication", "1"});
      KafkaWriter.requireTopic(bootstrap, "made", 4);
      IllegalStateException wrong = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
          () -> KafkaWriter.requireTopic(bootstrap, "made", 8));
      assertTrue(wrong.getMessage().contains("4 partitions"), wrong.getMessage());
    }
  }

  /** With no stream consuming, lag only grows; the tripwire must stop the run early and say so. */
  @Test
  void tripwireStopsARunThatCannotKeepUp() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0")) {
      kafka.start();
      String bootstrap = kafka.getBootstrapServers();
      KafkaWriter.createTopic(bootstrap, "nobody", 2, (short) 1);
      Path lakeFile = dir.resolve("lake.properties");
      Files.writeString(lakeFile, "uri=jdbc:sqlite:" + dir.resolve("catalog.db") + "\n"
          + "warehouse=" + dir.resolve("warehouse").toUri() + "\n");
      Path out = dir.resolve("tripped");
      try (JdbcCatalog c = Lake.catalog(Lake.load(lakeFile))) {
        Tables.ensure(c, "nobody");
        IllegalStateException e = org.junit.jupiter.api.Assertions.assertThrows(IllegalStateException.class,
            () -> Drive.run(bootstrap, "nobody", new Generator.Config(3, 2, 0, 0, 20_000, Long.MAX_VALUE), 200_000,
                1_000, new Probe(c.loadTable(Tables.id("nobody", Tables.EVENTS))),
                new Drive.LagSampler(bootstrap, "nobody", "nobody", 100, 3), out, 30));
        assertTrue(e.getMessage().startsWith("tripwire"), e.getMessage());
      }
      assertTrue(Files.exists(out.resolve("tripwire.txt")));
      long sent = 0;
      List<String> seconds = Files.readAllLines(out.resolve("producer_seconds.csv"));
      for (String line : seconds.subList(1, seconds.size())) {
        sent += Long.parseLong(line.split(",")[1]);
      }
      assertTrue(sent < 30_000, "sending must stop within seconds, not run for 200 s: " + sent);
    }
  }
}
