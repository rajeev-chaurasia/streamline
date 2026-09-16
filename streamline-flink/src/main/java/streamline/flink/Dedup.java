package streamline.flink;

import java.time.Duration;
import org.apache.flink.api.common.functions.OpenContext;
import org.apache.flink.api.common.state.StateTtlConfig;
import org.apache.flink.api.common.state.ValueState;
import org.apache.flink.api.common.state.ValueStateDescriptor;
import org.apache.flink.streaming.api.functions.KeyedProcessFunction;
import org.apache.flink.util.Collector;
import streamline.core.Event;
import streamline.core.Rules;

/** Passes the first copy of each event id and drops repeats within the horizon. */
final class Dedup extends KeyedProcessFunction<String, Event, Event> {
  private static final long serialVersionUID = 1L;
  private transient ValueState<Boolean> seen;

  @Override
  public void open(OpenContext ctx) {
    ValueStateDescriptor<Boolean> d = new ValueStateDescriptor<>("seen", Boolean.class);
    d.enableTimeToLive(StateTtlConfig.newBuilder(Duration.ofMillis(Rules.DEDUP_HORIZON_MS)).build());
    seen = getRuntimeContext().getState(d);
  }

  @Override
  public void processElement(Event e, Context ctx, Collector<Event> out) throws Exception {
    if (seen.value() == null) {
      seen.update(true);
      out.collect(e);
    }
  }
}
