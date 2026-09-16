package streamline.load;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.NewTopic;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.serialization.ByteArraySerializer;

/** Topic setup and producer settings shared by every way of writing load. */
public final class KafkaWriter {
  private KafkaWriter() {}

  public static void createTopic(String bootstrap, String topic, int partitions, short replication) {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
      admin.createTopics(List.of(new NewTopic(topic, partitions, replication)
          .configs(Map.of("min.insync.replicas", replication > 1 ? "2" : "1",
              "unclean.leader.election.enable", "false")))).all().get();
    } catch (InterruptedException | ExecutionException e) {
      throw new IllegalStateException("cannot create topic " + topic, e);
    }
  }

  /**
   * Idempotent, acks from every in-sync replica, and retries for as long as
   * any injected fault lasts, so a send never fails during a fault and the
   * generator's expectation stays ground truth.
   */
  public static KafkaProducer<byte[], byte[]> producer(String bootstrap) {
    return new KafkaProducer<>(Map.of(
        ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap,
        ProducerConfig.ACKS_CONFIG, "all",
        ProducerConfig.ENABLE_IDEMPOTENCE_CONFIG, true,
        ProducerConfig.DELIVERY_TIMEOUT_MS_CONFIG, 600_000,
        ProducerConfig.LINGER_MS_CONFIG, 5,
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
