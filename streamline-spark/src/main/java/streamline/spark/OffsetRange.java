package streamline.spark;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;

/**
 * The exact Kafka records a replay reads: per partition, a start offset and
 * an exclusive end, recorded when the stream finished. Replaying a fixed
 * range rather than "whatever is there now" is what makes the batch path a
 * replay of the same records.
 */
public record OffsetRange(String topic, Map<Integer, long[]> partitions) {
  public static OffsetRange read(String topic, Path csv) {
    Map<Integer, long[]> m = new TreeMap<>();
    try {
      List<String> lines = Files.readAllLines(csv);
      if (lines.isEmpty() || !lines.get(0).equals("partition,start,end")) {
        throw new IllegalArgumentException(csv + " must start with partition,start,end");
      }
      for (String line : lines.subList(1, lines.size())) {
        String[] f = line.split(",");
        m.put(Integer.parseInt(f[0]), new long[] {Long.parseLong(f[1]), Long.parseLong(f[2])});
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    return new OffsetRange(topic, m);
  }

  public long records() {
    return partitions.values().stream().mapToLong(r -> r[1] - r[0]).sum();
  }

  String startJson() {
    return json(0);
  }

  String endJson() {
    return json(1);
  }

  private String json(int which) {
    StringBuilder b = new StringBuilder("{\"").append(topic).append("\":{");
    String sep = "";
    for (var e : partitions.entrySet()) {
      b.append(sep).append('"').append(e.getKey()).append("\":").append(e.getValue()[which]);
      sep = ",";
    }
    return b.append("}}").toString();
  }
}
