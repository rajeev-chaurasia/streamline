package streamline.load;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.io.Writer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import org.apache.iceberg.FileScanTask;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

/**
 * Watches for marker events from outside the pipeline, on the producer's
 * own clock, so its delays need no clock agreement between machines. It
 * refreshes table metadata every {@link #POLL_MS} and reads only the files
 * each new append added. A marker's seen time is when the refresh that
 * exposed it returned; the poll interval bounds how late that can be.
 */
public final class Probe implements Runnable {
  public static final long POLL_MS = 100;
  private static final Schema ID = new Schema(Types.NestedField.required(1, "event_id", Types.StringType.get()));

  private record Marker(long producedMs, long[] seen) {}

  private final Table table;
  private final Map<String, Marker> markers = new ConcurrentHashMap<>();
  private volatile boolean stop;
  private Long lastSnapshot;

  public Probe(Table table) {
    this.table = table;
    table.refresh();
    this.lastSnapshot = table.currentSnapshot() == null ? null : table.currentSnapshot().snapshotId();
  }

  public void mark(String eventId, long producedMs) {
    markers.put(eventId, new Marker(producedMs, new long[] {-1, -1}));
  }

  public boolean allSeen() {
    return markers.values().stream().allMatch(m -> m.seen()[0] >= 0);
  }

  public void stop() {
    stop = true;
  }

  @Override
  public void run() {
    while (!stop) {
      try {
        poll();
        Thread.sleep(POLL_MS);
      } catch (InterruptedException e) {
        Thread.currentThread().interrupt();
        return;
      }
    }
  }

  void poll() {
    table.refresh();
    long seenAt = System.currentTimeMillis();
    Snapshot current = table.currentSnapshot();
    if (current == null || Long.valueOf(current.snapshotId()).equals(lastSnapshot)) {
      return;
    }
    var scan = lastSnapshot == null
        ? table.newIncrementalAppendScan().toSnapshot(current.snapshotId())
        : table.newIncrementalAppendScan().fromSnapshotExclusive(lastSnapshot).toSnapshot(current.snapshotId());
    Set<String> pending = new HashSet<>();
    markers.forEach((id, m) -> {
      if (m.seen()[0] < 0) {
        pending.add(id);
      }
    });
    try (CloseableIterable<FileScanTask> tasks = scan.planFiles()) {
      for (FileScanTask t : tasks) {
        try (CloseableIterable<Record> rows = Parquet.read(table.io().newInputFile(t.file().location()))
            .project(ID).createReaderFunc(s -> GenericParquetReaders.buildReader(ID, s)).build()) {
          for (Record r : rows) {
            String id = (String) r.get(0);
            if (pending.remove(id)) {
              Marker m = markers.get(id);
              m.seen()[0] = seenAt;
              m.seen()[1] = current.snapshotId();
            }
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    lastSnapshot = current.snapshotId();
  }

  /** One row per marker; a marker never seen keeps empty seen columns rather than being dropped. */
  public void write(Path csv) {
    try (Writer w = Files.newBufferedWriter(csv)) {
      w.write("marker,produced_ms,seen_ms,snapshot_id\n");
      for (var e : markers.entrySet().stream().sorted(Map.Entry.comparingByKey()).toList()) {
        long[] s = e.getValue().seen();
        w.write(e.getKey() + "," + e.getValue().producedMs() + "," + (s[0] < 0 ? "" : s[0]) + ","
            + (s[1] < 0 ? "" : s[1]) + "\n");
      }
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
  }
}
