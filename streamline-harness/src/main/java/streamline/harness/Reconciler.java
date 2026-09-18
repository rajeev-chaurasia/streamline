package streamline.harness;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

/**
 * Validate, repair what the report names, validate again, for at most a
 * fixed number of rounds. Every report is kept, the first one especially:
 * the evidence publishes how many runs needed a repair, not only that the
 * last report was clean.
 */
public final class Reconciler {
  private final Validation validation;
  private final Path outDir;
  private final List<String> repairCommand;
  private final int maxRounds;

  /**
   * @param repairCommand run with the path of the latest report appended; on
   *     a cluster it submits the Spark repair, in tests it starts it locally
   */
  public Reconciler(Validation validation, Path outDir, List<String> repairCommand, int maxRounds) {
    this.validation = validation;
    this.outDir = outDir;
    this.repairCommand = repairCommand;
    this.maxRounds = maxRounds;
  }

  public Map<String, Object> run() throws SQLException, IOException, InterruptedException {
    Files.createDirectories(outDir);
    Map<String, Object> first = validation.report();
    Path report = write("pre_reconcile.json", first);
    Map<String, Object> last = first;
    int rounds = 0;
    while (!Validation.clean(last) && rounds < maxRounds) {
      rounds++;
      repair(report, rounds);
      last = validation.report();
      report = write("round_" + rounds + ".json", last);
    }
    write("post_reconcile.json", last);
    Map<String, Object> summary = new LinkedHashMap<>();
    summary.put("clean_before", Validation.clean(first));
    summary.put("clean_after", Validation.clean(last));
    summary.put("repair_rounds", rounds);
    for (String k : new String[] {"divergent_windows", "missing_partitions", "partitions_with_wrong_rows"}) {
      summary.put(k + "_before", first.get(k));
      summary.put(k + "_after", last.get(k));
    }
    write("reconcile.json", summary);
    return summary;
  }

  private void repair(Path report, int round) throws IOException, InterruptedException {
    List<String> cmd = new ArrayList<>(repairCommand);
    cmd.add(report.toString());
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true)
        .redirectOutput(outDir.resolve("repair_" + round + ".log").toFile()).start();
    if (!p.waitFor(30, TimeUnit.MINUTES) || p.exitValue() != 0) {
      p.destroyForcibly();
      throw new IllegalStateException("repair round " + round + " failed; see repair_" + round + ".log");
    }
  }

  private Path write(String name, Map<String, Object> report) throws IOException {
    Path p = outDir.resolve(name);
    Main.JSON.writeValue(p.toFile(), report);
    return p;
  }
}
