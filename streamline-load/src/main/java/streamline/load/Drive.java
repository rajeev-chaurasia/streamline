package streamline.load;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.locks.LockSupport;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.OffsetSpec;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.TopicPartition;
import streamline.core.Args;
import streamline.core.Rules;
import streamline.lake.Lake;
import streamline.lake.Tables;

/**
 * The measured load. Each partition gets its own producer thread sending on
 * a fixed schedule that never waits for acknowledgements, so a slow
 * pipeline shows up as lag rather than as a lower offered rate. Produce
 * times come from the wall clock. Writes, into the output directory:
 * producer_seconds.csv, lag.csv, probe.csv, the expectation files and
 * offsets.csv.
 */
public final class Drive {
  private Drive() {}

  public static void main(String[] argv) throws Exception {
    Map<String, String> defaults = Map.of("partitions", "24", "replication", "3", "seed", "1",
        "duplicate-rate", "0.01", "late-rate", "0.001", "max-delay-ms", "20000", "v2-from", "never",
        "drain-timeout-s", "300", "tripwire-lag", "off", "tripwire-seconds", "60");
    Args a = Args.parse(argv, Set.of("bootstrap", "topic", "group", "records", "rate", "out", "lake", "namespace",
        "partitions", "replication", "seed", "duplicate-rate", "late-rate", "max-delay-ms", "v2-from",
        "drain-timeout-s", "tripwire-lag", "tripwire-seconds"));
    Path out = Path.of(a.get("out"));
    Files.createDirectories(out);
    Files.writeString(out.resolve("drive-args.txt"), a.effective(defaults) + "\n");
    String bootstrap = a.get("bootstrap");
    String topic = a.get("topic");
    int partitions = (int) a.getLong("partitions", 24);
    String v2 = a.get("v2-from", "never");
    Generator.Config cfg = new Generator.Config(a.getLong("seed", 1), partitions,
        a.getDouble("duplicate-rate", 0.01), a.getDouble("late-rate", 0.001), a.getLong("max-delay-ms", 20_000),
        v2.equals("never") ? Long.MAX_VALUE : Long.parseLong(v2));
    KafkaWriter.createTopic(bootstrap, topic, partitions, (short) a.getLong("replication", 3));
    try (var catalog = Lake.catalog(Lake.load(Path.of(a.get("lake"))))) {
      Tables.ensure(catalog, a.get("namespace"));
      Probe probe = new Probe(catalog.loadTable(Tables.id(a.get("namespace"), Tables.EVENTS)));
      String tripwire = a.get("tripwire-lag", "off");
      LagSampler lag = new LagSampler(bootstrap, topic, a.get("group"),
          tripwire.equals("off") ? Long.MAX_VALUE : Long.parseLong(tripwire), a.getLong("tripwire-seconds", 60));
      run(bootstrap, topic, cfg, a.getLong("records"), a.getLong("rate"), probe, lag, out,
          a.getLong("drain-timeout-s", 300));
    }
  }

  public static void run(String bootstrap, String topic, Generator.Config cfg, long records, long rate, Probe probe,
      LagSampler lag, Path out, long drainTimeoutS) throws Exception {
    if (records % cfg.partitions() != 0 || rate % cfg.partitions() != 0) {
      throw new IllegalArgumentException("records and rate must divide evenly across partitions");
    }
    long budget = records / cfg.partitions();
    double perPartitionRate = (double) rate / cfg.partitions();
    Map<Long, long[]> seconds = new ConcurrentHashMap<>();
    AtomicLong failed = new AtomicLong();
    List<Expectation> expectations = new ArrayList<>();
    Thread probeThread = new Thread(probe, "probe");
    Thread lagThread = new Thread(lag, "lag");
    probeThread.start();
    lagThread.start();
    long startNs = System.nanoTime() + 1_000_000_000L;
    List<Thread> senders = new ArrayList<>();
    for (int p = 0; p < cfg.partitions(); p++) {
      Expectation exp = new Expectation();
      expectations.add(exp);
      int partition = p;
      Thread t = new Thread(() -> send(bootstrap, topic, cfg, partition, budget, perPartitionRate, startNs, exp,
          seconds, failed, partition == 0 ? probe : null, lag), "producer-" + p);
      senders.add(t);
      t.start();
    }
    for (Thread t : senders) {
      t.join();
    }
    // Keep sampling until the stream has committed everything, or give up
    // and say so: the files record a drain that never finished.
    long deadline = System.currentTimeMillis() + drainTimeoutS * 1_000;
    while ((!lag.drained() || !probe.allSeen()) && !lag.tripped() && System.currentTimeMillis() < deadline) {
      Thread.sleep(500);
    }
    lag.stop();
    probe.stop();
    lagThread.join();
    probeThread.join();

    Expectation all = new Expectation();
    expectations.forEach(all::merge);
    all.write(out);
    KafkaWriter.writeOffsets(bootstrap, topic, out.resolve("offsets.csv"));
    probe.write(out.resolve("probe.csv"));
    lag.write(out.resolve("lag.csv"));
    try (Writer w = Files.newBufferedWriter(out.resolve("producer_seconds.csv"))) {
      w.write("second,sent,acked,failed\n");
      for (var e : new TreeMap<>(seconds).entrySet()) {
        long[] v = e.getValue();
        w.write(e.getKey() + "," + v[0] + "," + v[1] + "," + v[2] + "\n");
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    if (lag.tripped()) {
      Files.writeString(out.resolve("tripwire.txt"), "lag stayed above the tripwire; sending stopped early\n");
      throw new IllegalStateException("tripwire: the stream fell behind and did not recover; this run cannot count");
    }
    if (failed.get() > 0) {
      throw new IllegalStateException(failed.get() + " sends failed; the expectation is not ground truth");
    }
  }

  private static void send(String bootstrap, String topic, Generator.Config cfg, int partition, long budget,
      double rate, long startNs, Expectation exp, Map<Long, long[]> seconds, AtomicLong failed, Probe probe,
      LagSampler lag) {
    Generator g = new Generator(cfg, partition, budget);
    long lastMarkerSecond = -1;
    try (KafkaProducer<byte[], byte[]> producer = KafkaWriter.producer(bootstrap)) {
      for (long i = 0; !g.done() && !lag.tripped(); i++) {
        long due = startNs + (long) (i * 1e9 / rate);
        long wait = due - System.nanoTime();
        if (wait > 0) {
          LockSupport.parkNanos(wait);
        }
        long now = System.currentTimeMillis();
        Outgoing o = g.next(now);
        long second = now / 1_000;
        bump(seconds, second, 0);
        if (probe != null && second != lastMarkerSecond && o.kind() == Outgoing.Kind.DATA
            && !Rules.isLate(o.event())) {
          probe.mark(o.event().eventId(), now);
          lastMarkerSecond = second;
        }
        producer.send(KafkaWriter.record(topic, o), (meta, err) -> {
          long ackSecond = System.currentTimeMillis() / 1_000;
          if (err == null) {
            exp.accept(o);
            bump(seconds, ackSecond, 1);
          } else {
            failed.incrementAndGet();
            bump(seconds, ackSecond, 2);
          }
        });
      }
      producer.flush();
    }
  }

  private static void bump(Map<Long, long[]> seconds, long second, int column) {
    long[] v = seconds.computeIfAbsent(second, s -> new long[3]);
    synchronized (v) {
      v[column]++;
    }
  }

  /**
   * Per second, records Kafka holds minus records the stream has committed.
   * The Kafka source commits its offsets when a checkpoint completes, the
   * same moment the Iceberg sink commits, so this is the backlog not yet
   * visible in Iceberg.
   */
  public static final class LagSampler implements Runnable {
    private final String bootstrap;
    private final String topic;
    private final String group;
    private final Map<Long, long[]> samples = new TreeMap<>();
    private final long tripwireLag;
    private final long tripwireSeconds;
    private volatile boolean stop;
    private volatile boolean tripped;
    private volatile long lastLag = -1;
    private long secondsAbove;

    /** Lag above {@code tripwireLag} for {@code tripwireSeconds} samples in a row trips the run. */
    public LagSampler(String bootstrap, String topic, String group, long tripwireLag, long tripwireSeconds) {
      this.bootstrap = bootstrap;
      this.topic = topic;
      this.group = group;
      this.tripwireLag = tripwireLag;
      this.tripwireSeconds = tripwireSeconds;
    }

    public boolean tripped() {
      return tripped;
    }

    boolean drained() {
      return lastLag == 0;
    }

    void stop() {
      stop = true;
    }

    @Override
    public void run() {
      try (Admin admin = Admin.create(Map.of("bootstrap.servers", bootstrap))) {
        while (!stop) {
          long second = System.currentTimeMillis() / 1_000;
          sample(admin, second);
          long next = (second + 1) * 1_000 - System.currentTimeMillis();
          if (next > 0) {
            Thread.sleep(next);
          }
        }
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
      }
    }

    private void sample(Admin admin, long second) {
      try {
        var desc = admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic);
        Map<TopicPartition, OffsetSpec> latest = new HashMap<>();
        for (var p : desc.partitions()) {
          latest.put(new TopicPartition(topic, p.partition()), OffsetSpec.latest());
        }
        long end = 0;
        for (var r : admin.listOffsets(latest).all().get().values()) {
          end += r.offset();
        }
        long committed = 0;
        for (var o : admin.listConsumerGroupOffsets(group).partitionsToOffsetAndMetadata().get().values()) {
          if (o != null) {
            committed += o.offset();
          }
        }
        synchronized (samples) {
          samples.put(second, new long[] {end, committed});
        }
        lastLag = end - committed;
        secondsAbove = lastLag > tripwireLag ? secondsAbove + 1 : 0;
        if (secondsAbove >= tripwireSeconds) {
          tripped = true;
        }
      } catch (Exception e) {
        // A sample lost to a broker fault is a gap in lag.csv, not a reason
        // to stop measuring.
      }
    }

    void write(Path csv) {
      try (Writer w = Files.newBufferedWriter(csv)) {
        w.write("second,end_offsets,committed_offsets,lag\n");
        synchronized (samples) {
          for (var e : samples.entrySet()) {
            long[] v = e.getValue();
            w.write(e.getKey() + "," + v[0] + "," + v[1] + "," + (v[0] - v[1]) + "\n");
          }
        }
      } catch (IOException e) {
        throw new UncheckedIOException(e);
      }
    }
  }
}
