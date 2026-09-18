package streamline.it;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.testcontainers.kafka.KafkaContainer;
import streamline.core.Event;
import streamline.harness.LakeStack;
import streamline.harness.Reconciler;
import streamline.harness.Trino;
import streamline.harness.Validation;
import streamline.lake.Tables;
import streamline.load.Expectation;
import streamline.load.Generator;
import streamline.load.KafkaWriter;

/**
 * Damage a finished run three ways, a lost events partition, a wrong window
 * in the stream's table and a whole hour gone from the replay's table, and
 * let reconciliation find and repair all of it from Kafka without help.
 */
class ReconcileTest {
  @TempDir Path dir;

  @Test
  void reconciliationRepairsWhatValidationFinds() throws Exception {
    try (KafkaContainer kafka = new KafkaContainer("apache/kafka:4.1.0"); LakeStack stack = new LakeStack()) {
      kafka.start();
      String bootstrap = kafka.getBootstrapServers();
      KafkaWriter.createTopic(bootstrap, "events", 4, (short) 1);
      // Starts a minute before an hour boundary so the run spans two hours
      // and the repair has an hour it must leave alone.
      Expectation exp = KafkaWriter.fill(bootstrap, "events", new Generator.Config(23, 4, 0.01, 0.002, 20_000,
          Long.MAX_VALUE), 60_000, 1_699_999_140_000L, 400);
      exp.write(dir.resolve("expected"));
      Path offsets = dir.resolve("offsets.csv");
      KafkaWriter.writeOffsets(bootstrap, "events", offsets);
      Path lakeFile = dir.resolve("lake.properties");
      StringBuilder props = new StringBuilder();
      stack.lake().forEach((k, v) -> props.append(k).append('=').append(v).append('\n'));
      Files.writeString(lakeFile, props.toString());

      Jobs.flink(dir.resolve("flink.log"), "--bootstrap", bootstrap, "--topic", "events", "--lake", lakeFile.toString(),
          "--namespace", "rec", "--checkpoint-dir", dir.resolve("checkpoints").toUri().toString(),
          "--checkpoint-ms", "1000", "--bounded", "true");
      Jobs.spark(dir.resolve("spark.log"), "--bootstrap", bootstrap, "--topic", "events", "--offsets",
          offsets.toString(), "--lake", lakeFile.toString(), "--namespace", "rec", "--report",
          dir.resolve("replay.json").toString());

      try (Trino t = new Trino(stack.trinoUrl())) {
        Validation v = new Validation(t, "rec");
        v.loadExpected(dir.resolve("expected"));
        assertTrue(Validation.clean(v.report()), "the run must start clean");

        Tables.Partition lost = exp.partitions().keySet().stream().reduce((a, b) -> b).orElseThrow();
        List<String> sources = new ArrayList<>();
        for (int id = 0; id < Generator.SOURCES; id++) {
          if (Tables.partitionOf(new Event("x", id, 0, 0, 0, 0, 1, null)).bucket() == lost.bucket()) {
            sources.add(Integer.toString(id));
          }
        }
        t.execute("DELETE FROM lake.rec.events WHERE " + Validation.millis("event_time") + " / 3600000 = "
            + lost.hour() + " AND source_id IN (" + String.join(",", sources) + ")");
        var window = exp.windows().keySet().iterator().next();
        t.execute("UPDATE lake.rec.agg_stream SET event_count = event_count + 1 WHERE category = "
            + window.category() + " AND " + Validation.millis("window_start") + " = " + window.windowStartMs());
        t.execute("DELETE FROM lake.rec.agg_batch WHERE " + Validation.millis("window_start") + " / 3600000 = "
            + lost.hour());

        List<String> repair = Jobs.command("spark.target", "streamline.spark.Repair", List.of("-Dspark.master=local[2]"));
        repair.addAll(List.of("--bootstrap", bootstrap, "--topic", "events", "--offsets", offsets.toString(),
            "--lake", lakeFile.toString(), "--namespace", "rec", "--out", dir.resolve("plan.json").toString(),
            "--report"));
        Map<String, Object> s = new Reconciler(v, dir.resolve("reconcile"), repair, 2).run();

        assertEquals(false, s.get("clean_before"), s.toString());
        assertEquals(true, s.get("clean_after"), s.toString());
        assertEquals(1, s.get("repair_rounds"), s.toString());
        assertEquals(2L, s.get("missing_partitions_before"), s.toString());
        assertTrue(((Number) s.get("divergent_windows_before")).longValue() > 0, s.toString());
        String plan = Files.readString(dir.resolve("plan.json"));
        assertEquals(true, plan.contains("\"agg_batch_hours\": [" + lost.hour() + "]"), plan);
      }
    }
  }
}
