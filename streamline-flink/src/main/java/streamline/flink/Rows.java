package streamline.flink;

import org.apache.flink.table.data.GenericRowData;
import org.apache.flink.table.data.RowData;
import org.apache.flink.table.data.StringData;
import org.apache.flink.table.data.TimestampData;
import streamline.core.Aggregate;
import streamline.core.Event;
import streamline.core.WindowKey;

/** Events and window results in the column order of {@link streamline.lake.Tables}. */
final class Rows {
  private Rows() {}

  /** {@code withUnit} follows the table's schema when the job started, not the record's version. */
  static RowData event(Event e, boolean withUnit) {
    GenericRowData r = new GenericRowData(withUnit ? 8 : 7);
    r.setField(0, StringData.fromString(e.eventId()));
    r.setField(1, e.sourceId());
    r.setField(2, e.category());
    r.setField(3, TimestampData.fromEpochMillis(e.eventTimeMs()));
    r.setField(4, TimestampData.fromEpochMillis(e.produceTimeMs()));
    r.setField(5, e.value());
    r.setField(6, e.schemaVersion());
    if (withUnit) {
      r.setField(7, e.unit() == null ? null : StringData.fromString(e.unit()));
    }
    return r;
  }

  static RowData aggregate(WindowKey k, Aggregate a) {
    return GenericRowData.of(
        k.category(), TimestampData.fromEpochMillis(k.windowStartMs()),
        a.count(), a.sum(), a.min(), a.max(), a.v2Count());
  }
}
