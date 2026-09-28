package streamline.spark;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import org.apache.iceberg.Table;
import org.apache.iceberg.actions.RewriteDataFiles;
import org.apache.iceberg.spark.actions.SparkActions;
import org.apache.spark.sql.SparkSession;
import streamline.core.Args;
import streamline.lake.Lake;
import streamline.lake.Tables;

/**
 * Rewrites the stream's many small files into few large ones. A checkpoint
 * every two seconds leaves a file per partition per commit, and reading
 * thousands of them is what would slow every query and every later commit.
 * The tables are append-only, so a rewrite running beside the stream cannot
 * conflict with its appends; Iceberg checks that at commit.
 */
public final class Compact {
  static final List<String> TABLES = List.of(Tables.EVENTS, Tables.EVENTS_LATE, Tables.AGG_STREAM);

  private Compact() {}

  public static void main(String[] argv) throws IOException {
    Args a = Args.parse(argv, Set.of("lake", "namespace", "out"));
    Map<String, String> lake = Lake.load(Path.of(a.get("lake")));
    SparkSession spark = Replay.session(SparkSession.builder().appName("streamline-compact"), lake);
    Map<String, Object> result = run(spark, lake, a.get("namespace"));
    Files.writeString(Path.of(a.get("out")), new ObjectMapper().writeValueAsString(result) + "\n");
    spark.stop();
  }

  /** Per table: data files before and after, and how many were rewritten into how many. */
  public static Map<String, Object> run(SparkSession spark, Map<String, String> lake, String ns) {
    Map<String, Object> out = new LinkedHashMap<>();
    try (var catalog = Lake.catalog(lake)) {
      for (String name : TABLES) {
        Table t = catalog.loadTable(Tables.id(ns, name));
        long before = dataFiles(t);
        // One commit for the whole rewrite: committing groups separately lets
        // them race each other, and a group that loses is skipped silently.
        RewriteDataFiles.Result r = SparkActions.get(spark).rewriteDataFiles(t)
            .option("min-input-files", "2")
            .execute();
        t.refresh();
        out.put(name, Map.of("files_before", before, "files_after", dataFiles(t),
            "rewritten", (long) r.rewrittenDataFilesCount(), "added", (long) r.addedDataFilesCount()));
      }
    }
    return out;
  }

  static long dataFiles(Table t) {
    t.refresh();
    return t.currentSnapshot() == null ? 0
        : Long.parseLong(t.currentSnapshot().summary().getOrDefault("total-data-files", "0"));
  }
}
