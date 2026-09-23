package streamline.load;

import java.util.Set;
import streamline.core.Args;

/**
 * Creates a run's topic and waits for every partition to have a leader and
 * a full ISR. It runs before the stream starts, so the stream is already
 * reading when the paced driver sends its first record.
 */
public final class Topic {
  private Topic() {}

  public static void main(String[] argv) {
    Args a = Args.parse(argv, Set.of("bootstrap", "topic", "partitions", "replication"));
    KafkaWriter.createTopic(a.get("bootstrap"), a.get("topic"), (int) a.getLong("partitions"),
        (short) a.getLong("replication"));
    System.out.println("created " + a.get("topic"));
  }
}
