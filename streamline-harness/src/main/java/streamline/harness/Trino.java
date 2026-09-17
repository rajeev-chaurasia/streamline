package streamline.harness;

import java.sql.Connection;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Properties;

/** A thin JDBC wrapper: every validation is plain SQL that a reader can paste into Trino. */
public final class Trino implements AutoCloseable {
  private final Connection conn;

  public Trino(String url) throws SQLException {
    Properties p = new Properties();
    p.setProperty("user", "streamline");
    conn = DriverManager.getConnection(url, p);
  }

  public void execute(String sql) throws SQLException {
    try (Statement s = conn.createStatement()) {
      s.execute(sql);
    }
  }

  public List<Map<String, Object>> rows(String sql) throws SQLException {
    List<Map<String, Object>> out = new ArrayList<>();
    try (Statement s = conn.createStatement(); ResultSet r = s.executeQuery(sql)) {
      int n = r.getMetaData().getColumnCount();
      while (r.next()) {
        Map<String, Object> row = new LinkedHashMap<>();
        for (int i = 1; i <= n; i++) {
          row.put(r.getMetaData().getColumnLabel(i), r.getObject(i));
        }
        out.add(row);
      }
    }
    return out;
  }

  public long count(String sql) throws SQLException {
    return ((Number) rows(sql).get(0).values().iterator().next()).longValue();
  }

  @Override
  public void close() throws SQLException {
    conn.close();
  }
}
