package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import java.nio.file.Files;
import java.nio.file.Path;
import java.sql.DriverManager;
import java.sql.ResultSet;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

class InitCatalogTest {
  @TempDir
  Path dir;

  /** Trino's JDBC catalog refuses an empty database, so bring-up has to create the tables first. */
  @Test
  void createsTheCatalogTablesInAnEmptyDatabase() throws Exception {
    Path db = dir.resolve("catalog.db");
    Path props = dir.resolve("lake.properties");
    Files.writeString(props, "uri=jdbc:sqlite:" + db + "\nwarehouse=" + dir.resolve("warehouse").toUri() + "\n");

    assertEquals(0, Main.initCatalog(new String[] {"--lake", props.toString()}));

    try (var c = DriverManager.getConnection("jdbc:sqlite:" + db);
         ResultSet r = c.getMetaData().getTables(null, null, "iceberg_tables", null)) {
      assertEquals(true, r.next());
    }
    // A second run finds the tables already there and still succeeds.
    assertEquals(0, Main.initCatalog(new String[] {"--lake", props.toString()}));
  }
}
