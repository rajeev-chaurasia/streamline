package streamline.load;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;
import streamline.core.Args;

/**
 * Creates a topic and fills it as fast as Kafka accepts, with produce times
 * from a virtual clock. For end-to-end checks of correctness, never for
 * timing: the measured load runs use the paced driver.
 */
public final class Fill {
  private Fill() {}

  public static void main(String[] argv) {
    Map<String, String> defaults = Map.of("partitions", "4", "replication", "1", "rate", "1000", "seed", "1",
        "duplicate-rate", "0.01", "late-rate", "0.001", "max-delay-ms", "20000");
    Args a = Args.parse(argv, Set.of("bootstrap", "topic", "records", "out", "partitions", "replication", "rate",
        "seed", "duplicate-rate", "late-rate", "max-delay-ms", "v2-from"));
    String bootstrap = a.get("bootstrap");
    String topic = a.get("topic");
    Path out = Path.of(a.get("out"));
    int partitions = (int) a.getLong("partitions", 4);
    Generator.Config cfg = new Generator.Config(a.getLong("seed", 1), partitions,
        a.getDouble("duplicate-rate", 0.01), a.getDouble("late-rate", 0.001), a.getLong("max-delay-ms", 20_000),
        a.getLong("v2-from", Long.MAX_VALUE));
    long records = a.getLong("records");
    KafkaWriter.createTopic(bootstrap, topic, partitions, (short) a.getLong("replication", 1));
    Expectation exp = KafkaWriter.fill(bootstrap, topic, cfg, records, System.currentTimeMillis(),
        (int) a.getLong("rate", 1_000));
    exp.write(out);
    KafkaWriter.writeOffsets(bootstrap, topic, out.resolve("offsets.csv"));
    try {
      Files.writeString(out.resolve("fill-args.txt"), a.effective(defaults).toString() + "\n");
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    System.out.printf("wrote %d records to %s%n", exp.records(), topic);
  }
}
