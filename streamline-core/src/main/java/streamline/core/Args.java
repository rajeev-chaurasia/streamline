package streamline.core;

import java.util.HashMap;
import java.util.Map;
import java.util.Set;
import java.util.TreeMap;

/**
 * Strict {@code --name value} parsing shared by every entry point. An
 * unknown flag, a missing value or a stray word stops the program, because
 * a run that silently falls back to defaults produces evidence for a run
 * nobody asked for.
 */
public final class Args {
  private final Map<String, String> values = new HashMap<>();

  private Args() {}

  public static Args parse(String[] argv, Set<String> allowed) {
    Args a = new Args();
    for (int i = 0; i < argv.length; i++) {
      String k = argv[i];
      if (!k.startsWith("--")) {
        throw new IllegalArgumentException("unexpected argument " + k);
      }
      String name = k.substring(2);
      if (!allowed.contains(name)) {
        throw new IllegalArgumentException("unknown flag " + k);
      }
      if (i + 1 >= argv.length || argv[i + 1].startsWith("--")) {
        throw new IllegalArgumentException(k + " needs a value");
      }
      if (a.values.put(name, argv[++i]) != null) {
        throw new IllegalArgumentException(k + " given twice");
      }
    }
    return a;
  }

  public String get(String name) {
    String v = values.get(name);
    if (v == null) {
      throw new IllegalArgumentException("--" + name + " is required");
    }
    return v;
  }

  public String get(String name, String fallback) {
    return values.getOrDefault(name, fallback);
  }

  public long getLong(String name) {
    return Long.parseLong(get(name));
  }

  public long getLong(String name, long fallback) {
    return Long.parseLong(get(name, Long.toString(fallback)));
  }

  public double getDouble(String name, double fallback) {
    return Double.parseDouble(get(name, Double.toString(fallback)));
  }

  /** Every flag with the value it took, defaults included, for the run record. */
  public Map<String, String> effective(Map<String, String> defaults) {
    Map<String, String> m = new TreeMap<>(defaults);
    m.putAll(values);
    return m;
  }
}
