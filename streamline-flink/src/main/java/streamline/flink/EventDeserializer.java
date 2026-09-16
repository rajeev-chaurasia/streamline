package streamline.flink;

import java.io.IOException;
import org.apache.flink.api.common.typeinfo.TypeInformation;
import org.apache.flink.connector.kafka.source.reader.deserializer.KafkaRecordDeserializationSchema;
import org.apache.flink.metrics.Counter;
import org.apache.flink.util.Collector;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import streamline.core.Event;
import streamline.core.EventCodec;

/**
 * Decodes with the shared codec. A record it cannot read is counted and
 * skipped rather than failing the job, since one bad record would otherwise
 * stop every partition behind it.
 */
final class EventDeserializer implements KafkaRecordDeserializationSchema<Event> {
  private static final long serialVersionUID = 1L;
  private transient Counter malformed;

  @Override
  public void open(org.apache.flink.api.common.serialization.DeserializationSchema.InitializationContext context) {
    malformed = context.getMetricGroup().counter("malformedRecords");
  }

  @Override
  public void deserialize(ConsumerRecord<byte[], byte[]> record, Collector<Event> out) throws IOException {
    try {
      out.collect(EventCodec.decode(record.value()));
    } catch (EventCodec.MalformedEventException e) {
      malformed.inc();
    }
  }

  @Override
  public TypeInformation<Event> getProducedType() {
    return TypeInformation.of(Event.class);
  }
}
