package streamline.it;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.TimeUnit;

/**
 * Starts the real job entry points in child JVMs, each on its own module's
 * classpath, so Flink and Spark never share one and the arguments go
 * through the same strict parser a cluster run uses.
 */
final class Jobs {
  private Jobs() {}

  static void flink(Path log, String... args) throws Exception {
    run("flink.target", "streamline.flink.StreamJob", List.of(), log, args);
  }

  /** Starts the streaming job without waiting, for runs where it must keep running. */
  static Process startFlink(Path log, String... args) throws IOException {
    List<String> cmd = command("flink.target", "streamline.flink.StreamJob", List.of());
    cmd.addAll(Arrays.asList(args));
    return new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
  }

  static void spark(Path log, String... args) throws Exception {
    run("spark.target", "streamline.spark.Replay", List.of("-Dspark.master=local[2]"), log, args);
  }

  /** The command line that starts {@code main} on its module's classpath, before its own arguments. */
  static List<String> command(String targetProp, String main, List<String> jvmArgs) throws IOException {
    Path target = Path.of(System.getProperty(targetProp));
    String cp = target.resolve("classes") + java.io.File.pathSeparator
        + Files.readString(target.resolve("job-classpath.txt")).trim();
    List<String> cmd = new ArrayList<>();
    cmd.add(Path.of(System.getProperty("java.home"), "bin", "java").toString());
    cmd.add("-Xmx2g");
    cmd.addAll(Arrays.asList(System.getProperty("jdk.opens").split(" ")));
    cmd.addAll(jvmArgs);
    cmd.add("-cp");
    cmd.add(cp);
    cmd.add(main);
    return cmd;
  }

  private static void run(String targetProp, String main, List<String> jvmArgs, Path log, String... args)
      throws IOException, InterruptedException {
    List<String> cmd = command(targetProp, main, jvmArgs);
    cmd.addAll(Arrays.asList(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).redirectOutput(log.toFile()).start();
    if (!p.waitFor(5, TimeUnit.MINUTES)) {
      p.destroyForcibly();
      throw new IllegalStateException(main + " did not finish in 5 minutes; see " + log);
    }
    if (p.exitValue() != 0) {
      throw new IllegalStateException(main + " exited " + p.exitValue() + "; see " + log);
    }
  }
}
