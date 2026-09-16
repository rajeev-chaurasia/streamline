package streamline.load;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.TreeMap;
import streamline.core.Aggregate;
import streamline.core.Event;
import streamline.core.Rules;
import streamline.core.WindowKey;
import streamline.lake.Tables;

/**
 * What the tables must contain, built from the generator's own knowledge of
 * every record Kafka acknowledged: which were resends, which were late. It
 * never runs the shared pipeline, so a bug there cannot hide in both the
 * result and its expectation.
 */
public final class Expectation {
  private final Map<WindowKey, Aggregate> windows = new TreeMap<>();
  private final Map<Tables.Partition, Long> partitions = new TreeMap<>();
  private long records;
  private long data;
  private long duplicates;
  private long late;
  private long ticks;

  public void accept(Outgoing o) {
    records++;
    switch (o.kind()) {
      case TICK -> ticks++;
      case DUPLICATE -> duplicates++;
      case DATA -> {
        data++;
        Event e = o.event();
        if (e.produceTimeMs() - e.eventTimeMs() > Rules.LATENESS_MS) {
          late++;
        } else {
          windows.merge(new WindowKey(e.category(), Math.floorDiv(e.eventTimeMs(), Rules.WINDOW_MS) * Rules.WINDOW_MS),
              Aggregate.of(e), Aggregate::merge);
          partitions.merge(Tables.partitionOf(e), 1L, Long::sum);
        }
      }
    }
  }

  public void merge(Expectation o) {
    o.windows.forEach((k, v) -> windows.merge(k, v, Aggregate::merge));
    o.partitions.forEach((k, v) -> partitions.merge(k, v, Long::sum));
    records += o.records;
    data += o.data;
    duplicates += o.duplicates;
    late += o.late;
    ticks += o.ticks;
  }

  public Map<WindowKey, Aggregate> windows() {
    return windows;
  }

  public Map<Tables.Partition, Long> partitions() {
    return partitions;
  }

  public long records() {
    return records;
  }

  public long duplicates() {
    return duplicates;
  }

  public long late() {
    return late;
  }

  public long ticks() {
    return ticks;
  }

  public void write(Path dir) {
    try {
      Files.createDirectories(dir);
      try (Writer w = Files.newBufferedWriter(dir.resolve("expected_aggs.csv"))) {
        w.write("category,window_start_ms,event_count,value_sum,value_min,value_max,v2_count\n");
        for (var en : windows.entrySet()) {
          Aggregate a = en.getValue();
          w.write(en.getKey().category() + "," + en.getKey().windowStartMs() + "," + a.count() + ","
              + a.sum() + "," + a.min() + "," + a.max() + "," + a.v2Count() + "\n");
        }
      }
      try (Writer w = Files.newBufferedWriter(dir.resolve("expected_partitions.csv"))) {
        w.write("hour,bucket,rows\n");
        for (var en : partitions.entrySet()) {
          w.write(en.getKey().hour() + "," + en.getKey().bucket() + "," + en.getValue() + "\n");
        }
      }
      Files.writeString(dir.resolve("expected.json"), String.format(
          "{\"records\": %d, \"data\": %d, \"duplicates\": %d, \"late\": %d, \"on_time\": %d, \"ticks\": %d}%n",
          records, data, duplicates, late, data - late, ticks));
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
