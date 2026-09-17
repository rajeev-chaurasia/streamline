package streamline.core;

public record WindowKey(int category, long windowStartMs) implements Comparable<WindowKey>, java.io.Serializable {
  @Override
  public int compareTo(WindowKey o) {
    int c = Integer.compare(category, o.category);
    return c != 0 ? c : Long.compare(windowStartMs, o.windowStartMs);
  }
}
