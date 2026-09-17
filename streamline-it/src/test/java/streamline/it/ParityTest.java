package streamline.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import org.apache.iceberg.jdbc.JdbcCatalog;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import streamline.lake.Lake;
import streamline.lake.TableReader;
import streamline.lake.Tables;
import streamline.load.Expectation;
import streamline.load.Generator;
import streamline.load.KafkaWriter;

/**
 * The claim in miniature: one topic, the streaming job and the batch replay
 * as separate programs, and three sources of truth that must agree row for
 * row: the stream's windows, the replay's windows, and what the generator
 * knows it sent.
 */
class ParityTest {
  @TempDir Path dir;

  @Test
  void streamReplayAndGeneratorAgree() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0")) {
      kafka.start();
      String bootstrap = kafka.getBootstrapServers();
      Generator.Config cfg = new Generator.Config(17, 6, 0.01, 0.001, 20_000, Long.MAX_VALUE);
      KafkaWriter.createTopic(bootstrap, "events", 6, (short) 1);
      Expectation exp = KafkaWriter.fill(bootstrap, "events", cfg, 120_000, 1_700_000_000_000L, 1_000);
      Path offsets = dir.resolve("offsets.csv");
      KafkaWriter.writeOffsets(bootstrap, "events", offsets);

      Path lakeFile = dir.resolve("lake.properties");
      Files.writeString(lakeFile, "uri=jdbc:sqlite:" + dir.resolve("catalog.db") + "\n"
          + "warehouse=" + dir.resolve("warehouse").toUri() + "\n");

      Jobs.flink(dir.resolve("flink.log"), "--bootstrap", bootstrap, "--topic", "events", "--lake", lakeFile.toString(),
          "--namespace", "parity", "--checkpoint-dir", dir.resolve("checkpoints").toUri().toString(),
          "--checkpoint-ms", "1000", "--bounded", "true");
      Path report = dir.resolve("replay.json");
      Jobs.spark(dir.resolve("spark.log"), "--bootstrap", bootstrap, "--topic", "events", "--offsets", offsets.toString(),
          "--lake", lakeFile.toString(), "--namespace", "parity", "--report", report.toString());

      try (JdbcCatalog c = Lake.catalog(Lake.load(lakeFile))) {
        var stream = TableReader.aggregates(c.loadTable(Tables.id("parity", Tables.AGG_STREAM)));
        var batch = TableReader.aggregates(c.loadTable(Tables.id("parity", Tables.AGG_BATCH)));
        assertFalse(stream.isEmpty());
        assertEquals(exp.windows(), stream);
        assertEquals(exp.windows(), batch);
        assertEquals(exp.late(), TableReader.count(c.loadTable(Tables.id("parity", Tables.EVENTS_LATE))));
        assertEquals(0, TableReader.count(c.loadTable(Tables.id("parity", Tables.WATERMARK_LATE))));
      }
      String json = Files.readString(report);
      assertEquals(true, json.contains("\"records\": 120000,"), json);
      assertEquals(true, json.contains("\"late\": " + exp.late() + ","), json);
    }
  }
}
