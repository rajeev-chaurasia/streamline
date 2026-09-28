package streamline.harness;

import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.TreeMap;
import org.apache.iceberg.Schema;
import org.apache.iceberg.Snapshot;
import org.apache.iceberg.Table;
import org.apache.iceberg.catalog.Catalog;
import org.apache.iceberg.types.Types;
import streamline.lake.Tables;

/**
 * What a mid-stream schema change left in the events table: every schema it
 * has had, how many commits were made under each, and the rows of each event
 * version with how many carry the added column. Version 2 rows written before
 * the stream restarted read the column as null; those written after carry it.
 */
public final class SchemaHistory {
  private SchemaHistory() {}

  public static Map<String, Object> measure(Catalog catalog, Trino trino, String namespace) throws SQLException {
    Table t = catalog.loadTable(Tables.id(namespace, Tables.EVENTS));
    List<Map<String, Object>> schemas = new ArrayList<>();
    for (Schema s : t.schemas().values()) {
      schemas.add(Map.of("id", s.schemaId(), "columns", s.columns().stream().map(Types.NestedField::name).toList()));
    }
    Map<String, Long> commits = new TreeMap<>();
    for (Snapshot s : t.snapshots()) {
      commits.merge(String.valueOf(s.schemaId()), 1L, Long::sum);
    }
    List<Map<String, Object>> rows = trino.rows("SELECT schema_version, count(*) AS rows, count(" + Tables.UNIT
        + ") AS with_unit FROM lake." + namespace + ".events GROUP BY 1 ORDER BY 1");
    return Map.of("current_schema_id", t.schema().schemaId(), "schemas", schemas, "snapshots_by_schema", commits,
        "rows_by_version", rows);
  }
}
