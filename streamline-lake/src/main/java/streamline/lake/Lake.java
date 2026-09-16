package streamline.lake;

import java.io.IOException;
import java.io.InputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Properties;
import org.apache.iceberg.CatalogProperties;
import org.apache.iceberg.jdbc.JdbcCatalog;

/**
 * Opens the Iceberg catalog from a properties file. The same file format
 * serves SQLite and a local directory in tests, Postgres and MinIO in the
 * compose stack, and Postgres and GCS on GKE, so no job has a code path
 * that only one environment exercises.
 */
public final class Lake {
  public static final String CATALOG_NAME = "lake";

  private Lake() {}

  public static Map<String, String> load(Path file) {
    Properties p = new Properties();
    try (InputStream in = Files.newInputStream(file)) {
      p.load(in);
    } catch (IOException e) {
      throw new UncheckedIOException(e);
    }
    Map<String, String> m = new HashMap<>();
    p.forEach((k, v) -> m.put(k.toString(), v.toString()));
    if (!m.containsKey(CatalogProperties.URI) || !m.containsKey(CatalogProperties.WAREHOUSE_LOCATION)) {
      throw new IllegalArgumentException(file + " must set uri and warehouse");
    }
    return m;
  }

  public static JdbcCatalog catalog(Map<String, String> props) {
    JdbcCatalog c = new JdbcCatalog();
    c.initialize(CATALOG_NAME, props);
    return c;
  }
}
