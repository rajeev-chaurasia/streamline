package streamline.harness;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.SerializationFeature;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Set;
import streamline.core.Args;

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
      throw new IllegalArgumentException("usage: validate|reconcile ...");
    }
    String[] rest = Arrays.copyOfRange(argv, 1, argv.length);
    int status = switch (argv[0]) {
      case "validate" -> validate(rest);
      case "reconcile" -> reconcile(rest);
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
