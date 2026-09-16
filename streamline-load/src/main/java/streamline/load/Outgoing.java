package streamline.load;

import streamline.core.Event;

/** One record a producer is about to send, with what the generator knows about it. */
public record Outgoing(int partition, Event event, byte[] value, Kind kind) {
  public enum Kind { DATA, DUPLICATE, TICK }
}
