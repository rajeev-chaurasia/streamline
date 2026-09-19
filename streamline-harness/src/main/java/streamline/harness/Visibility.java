package streamline.harness;

import java.io.IOException;
import java.io.OutputStreamWriter;
import java.io.Writer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import java.util.zip.GZIPOutputStream;
import org.apache.iceberg.DataFile;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.data.Record;
import org.apache.iceberg.data.parquet.GenericParquetReaders;
import org.apache.iceberg.io.CloseableIterable;
import org.apache.iceberg.parquet.Parquet;
import org.apache.iceberg.types.Types;

/**
 * For every row the stream wrote, when it became visible: the commit time
 * of the append snapshot that added its file, against the produce time the
 * row carries. Rows are grouped by (snapshot, produce millisecond), which
 * loses nothing at millisecond resolution and keeps the file small enough to
 * commit. Compaction and repair snapshots are skipped; the appended files
 * they replaced stay readable until snapshots are expired, which the runs
 * never do.
 */
public final class Visibility {
  private static final Schema PRODUCE = new Schema(
      Types.NestedField.required(5, "produce_time", Types.TimestampType.withZone()));

  private Visibility() {}

  public static long extract(Table table, Path out) throws IOException {
    table.refresh();
    List<Snapshot> snapshots = new ArrayList<>();
    table.snapshots().forEach(snapshots::add);
    snapshots.sort(Comparator.comparingLong(Snapshot::sequenceNumber));
    long rows = 0;
    try (Writer snaps = Files.newBufferedWriter(out.resolve("snapshots.csv"));
         Writer vis = new OutputStreamWriter(new GZIPOutputStream(Files.newOutputStream(out.resolve("visibility.csv.gz"))),
             StandardCharsets.UTF_8)) {
      snaps.write("snapshot_id,sequence,committed_at_ms,operation,added_records,added_files,flink_checkpoint\n");
      vis.write("snapshot_id,produce_ms,rows\n");
      for (Snapshot s : snapshots) {
        Map<String, String> sum = s.summary();
        snaps.write(s.snapshotId() + "," + s.sequenceNumber() + "," + s.timestampMillis() + "," + s.operation() + ","
            + sum.getOrDefault("added-records", "0") + "," + sum.getOrDefault("added-data-files", "0") + ","
            + sum.getOrDefault("flink.max-committed-checkpoint-id", "") + "\n");
        if (!"append".equals(s.operation())) {
          continue;
        }
        TreeMap<Long, Long> byMs = new TreeMap<>();
        for (DataFile f : s.addedDataFiles(table.io())) {
          try (CloseableIterable<Record> it = Parquet.read(table.io().newInputFile(f.location()))
              .project(PRODUCE).createReaderFunc(fs -> GenericParquetReaders.buildReader(PRODUCE, fs)).build()) {
            for (Record r : it) {
              byMs.merge(((OffsetDateTime) r.get(0)).toInstant().toEpochMilli(), 1L, Long::sum);
            }
          }
        }
        for (var e : byMs.entrySet()) {
          vis.write(s.snapshotId() + "," + e.getKey() + "," + e.getValue() + "\n");
          rows += e.getValue();
        }
      }
    }
    return rows;
  }
}
