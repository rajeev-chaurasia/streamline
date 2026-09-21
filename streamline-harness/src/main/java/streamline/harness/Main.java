package streamline.harness;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import streamline.core.Args;
import streamline.lake.Lake;
import streamline.lake.Tables;

/**
 * Entry point for the harness commands. Each command parses its own flags
 * strictly and writes a JSON report; a non-clean result exits non-zero so
 * a script can gate the next step on it.
 */
public final class Main {
  static final ObjectMapper JSON = new ObjectMapper().enable(SerializationFeature.INDENT_OUTPUT);

  private Main() {}

  public static void main(String[] argv) throws Exception {
    if (argv.length == 0) {
      throw new IllegalArgumentException("usage: validate|reconcile|evolve|pruning|visibility|export ...");
    }
    String[] rest = Arrays.copyOfRange(argv, 1, argv.length);
    int status = switch (argv[0]) {
      case "validate" -> validate(rest);
      case "reconcile" -> reconcile(rest);
      case "evolve" -> evolve(rest);
      case "pruning" -> pruning(rest);
      case "visibility" -> visibility(rest);
      case "export" -> export(rest);
      default -> throw new IllegalArgumentException("unknown command " + argv[0]);
    };
    System.exit(status);
  }

  /** The repair command is the remaining words after {@code --}, so it is never re-split by a shell. */
  static int reconcile(String[] argv) throws Exception {
    int sep = Arrays.asList(argv).indexOf("--");
    if (sep < 0 || sep == argv.length - 1) {
      throw new IllegalArgumentException("reconcile needs -- followed by the repair command");
    }
    Args a = Args.parse(Arrays.copyOfRange(argv, 0, sep), Set.of("trino", "namespace", "expected", "out-dir",
        "max-rounds"));
    List<String> repair = Arrays.asList(Arrays.copyOfRange(argv, sep + 1, argv.length));
    try (Trino t = new Trino(a.get("trino"))) {
      Validation v = new Validation(t, a.get("namespace"));
      v.loadExpected(Path.of(a.get("expected")));
      Map<String, Object> s = new Reconciler(v, Path.of(a.get("out-dir")), repair,
          (int) a.getLong("max-rounds", 2)).run();
      System.out.println(s);
      return Boolean.TRUE.equals(s.get("clean_after")) ? 0 : 1;
    }
  }

  /** Adds the version 2 column; the stream picks it up when it restarts from a savepoint. */
  static int evolve(String[] argv) {
    Args a = Args.parse(argv, Set.of("lake", "namespace"));
    try (var c = Lake.catalog(Lake.load(Path.of(a.get("lake"))))) {
      Tables.evolve(c, a.get("namespace"));
    }
    return 0;
  }

  static int pruning(String[] argv) throws Exception {
    Args a = Args.parse(argv, Set.of("trino", "namespace", "out"));
    try (Trino t = new Trino(a.get("trino"))) {
      JSON.writeValue(Path.of(a.get("out")).toFile(), Pruning.measure(t, a.get("namespace")));
    }
    return 0;
  }

  static int visibility(String[] argv) throws Exception {
    Args a = Args.parse(argv, Set.of("lake", "namespace", "out"));
    try (var c = Lake.catalog(Lake.load(Path.of(a.get("lake"))))) {
      long rows = Visibility.extract(c.loadTable(Tables.id(a.get("namespace"), Tables.EVENTS)), Path.of(a.get("out")));
      System.out.println("visibility rows: " + rows);
    }
    return 0;
  }

  static int export(String[] argv) throws Exception {
    Args a = Args.parse(argv, Set.of("trino", "namespace", "out"));
    try (Trino t = new Trino(a.get("trino"))) {
      Export.run(t, a.get("namespace"), Path.of(a.get("out")));
    }
    return 0;
  }

  static int validate(String[] argv) throws Exception {
    Args a = Args.parse(argv, Set.of("trino", "namespace", "expected", "out"));
    try (Trino t = new Trino(a.get("trino"))) {
      Validation v = new Validation(t, a.get("namespace"));
      v.loadExpected(Path.of(a.get("expected")));
      Map<String, Object> r = v.report();
      JSON.writeValue(Path.of(a.get("out")).toFile(), r);
      System.out.printf("divergent windows %s, missing partitions %s%n", r.get("divergent_windows"),
          r.get("missing_partitions"));
      return Validation.clean(r) ? 0 : 1;
    }
  }
}
