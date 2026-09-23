package streamline.load;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Topic setup and producer settings shared by every way of writing load. */
public final class KafkaWriter {
  private KafkaWriter() {}

  /**
   * Creates the topic and returns only once every partition has a leader
   * and a full ISR. Sending earlier makes the idempotent producer's first
   * batches fail with NOT_LEADER, then with out-of-order sequence numbers,
   * and with unbounded retries it stalls instead of failing.
   */
  public static void createTopic(String bootstrap, String topic, int partitions, short replication) {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, replication)
          .configs(Map.of("min.insync.replicas", replication > 1 ? "2" : "1",
              "unclean.leader.election.enable", "false")))).all().get();
      long deadline = System.currentTimeMillis() + 60_000;
      while (true) {
        var desc = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
        boolean ready = desc.partitions().size() == partitions && desc.partitions().stream()
            .allMatch(p -> p.leader() != null && !p.leader().isEmpty() && p.isr().size() == replication);
        if (ready) {
          return;
        }
        if (System.currentTimeMillis() > deadline) {
          throw new IllegalStateException("topic " + topic + " has partitions without a leader after 60 s");
        }
        Thread.sleep(200);
      }
    } catch (InterruptedException | ExecutionException e) {
      throw new IllegalStateException("cannot create topic " + topic, e);
    }
  }

  /** Fails unless the topic exists with the partition count the driver will write to. */
  public static void requireTopic(String bootstrap, String topic, int partitions) {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      var names = admin.listTopics().names().get();
      if (!names.contains(topic)) {
        throw new IllegalStateException("topic " + topic + " does not exist; create it before the stream starts");
      }
      int have = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions().size();
      if (have != partitions) {
        throw new IllegalStateException("topic " + topic + " has " + have + " partitions, not " + partitions);
      }
    } catch (InterruptedException | ExecutionException e) {
      throw new IllegalStateException("cannot describe topic " + topic, e);
    }
  }

  /**
   * Per partition, the first offset and the offset after the last record,
   * written as the CSV a replay reads.
   */
  public static void writeOffsets(String bootstrap, String topic, java.nio.file.Path csv) {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      var desc = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
      Map<TopicPartition, OffsetSpec> earliest = new java.util.HashMap<>();
      Map<TopicPartition, OffsetSpec> latest = new java.util.HashMap<>();
      for (var p : desc.partitions()) {
        earliest.put(new TopicPartition(topic, p.partition()), OffsetSpec.earliest());
        latest.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest());
      }
      var start = admin.listOffsets(earliest).all().get();
      var end = admin.listOffsets(latest).all().get();
      StringBuilder b = new StringBuilder("partition,start,end\n");
      for (int p = 0; p < desc.partitions().size(); p++) {
        TopicPartition tp = new TopicPartition(topic, p);
        b.append(p).append(',').append(start.get(tp).offset()).append(',').append(end.get(tp).offset()).append('\n');
      }
      java.nio.file.Files.writeString(csv, b.toString());
    } catch (InterruptedException | ExecutionException | java.io.IOException e) {
      throw new IllegalStateException("cannot record offsets of " + topic, e);
    }
  }

  /**
   * Idempotent, acks from every in-sync replica, and retries for as long as
   * any injected fault lasts, so a send never fails during a fault and the
   * generator's expectation stays ground truth. One request in flight: with
   * more, a first batch refused while leadership settles left the batches
   * behind it retrying out-of-order sequence errors forever. At about a
   * thousand records a second per producer, one in flight costs nothing.
   */
  public static KafkaProducer<byte[], byte[]> producer(String bootstrap) {
    return new KafkaProducer<>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.ACKS_CONFIG, "all",
        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 600_000,
        ProducerConfig.LINGER_MS_CONFIG, 5,
        ProducerConfig.MAX_IN_FLIGHT_REQUESTS_PER_CONNECTION, 1,
        ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class,
        ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, ByteArraySerializer.class));
  }

  public static ProducerRecord<byte[], byte[]> record(String topic, Outgoing o) {
    byte[] key = Integer.toString(o.event().sourceId()).getBytes(java.nio.charset.StandardCharsets.UTF_8);
    return new ProducerRecord<>(topic, o.partition(), key, o.value());
  }

  /**
   * Writes every partition's budget as fast as Kafka accepts it, stamping
   * produce times from a virtual clock at {@code ratePerSecond}. Tests use
   * it to get a realistic spread of times without waiting for them.
   */
  public static Expectation fill(String bootstrap, String topic, Generator.Config cfg, long records,
      long startMs, int ratePerSecond) {
    if (records % cfg.partitions() != 0) {
      throw new IllegalArgumentException("records must divide evenly across partitions");
    }
    long budget = records / cfg.partitions();
    Expectation exp = new Expectation();
    try (KafkaProducer<byte[], byte[]> producer = producer(bootstrap)) {
      List<Outgoing> sent = new ArrayList<>();
      List<Future<RecordMetadata>> acks = new ArrayList<>();
      for (int p = 0; p < cfg.partitions(); p++) {
        Generator g = new Generator(cfg, p, budget);
        for (long i = 0; !g.done(); i++) {
          Outgoing o = g.next(startMs + i * 1_000L * cfg.partitions() / ratePerSecond);
          sent.add(o);
          acks.add(producer.send(record(topic, o)));
        }
      }
      producer.flush();
      for (int i = 0; i < sent.size(); i++) {
        acks.get(i).get();
        exp.accept(sent.get(i));
      }
    } catch (InterruptedException | ExecutionException e) {
      throw new IllegalStateException("send failed, so the expectation is no longer ground truth", e);
    }
    return exp;
  }
}
