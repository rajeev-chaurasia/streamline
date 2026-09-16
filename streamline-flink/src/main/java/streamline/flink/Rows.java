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

  static RowData event(Event e) {
    return GenericRowData.of(
        StringData.fromString(e.eventId()), e.sourceId(), e.category(),
        TimestampData.fromEpochMillis(e.eventTimeMs()), TimestampData.fromEpochMillis(e.produceTimeMs()),
        e.value(), e.schemaVersion());
  }

  static RowData aggregate(WindowKey k, Aggregate a) {
    return GenericRowData.of(
        k.category(), TimestampData.fromEpochMillis(k.windowStartMs()),
        a.count(), a.sum(), a.min(), a.max(), a.v2Count());
  }
}
