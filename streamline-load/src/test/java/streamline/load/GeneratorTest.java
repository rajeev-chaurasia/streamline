package streamline.load;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;
import streamline.core.ReferencePipeline;
import streamline.core.Rules;

class GeneratorTest {
  static final Generator.Config CFG = new Generator.Config(11, 4, 0.05, 0.01, 20_000, Long.MAX_VALUE);

  /** Sends one partition's budget at a steady {@code perSecond} from {@code startMs}. */
  static List<Outgoing> drive(Generator.Config cfg, int partition, long budget, long startMs, int perSecond) {
    Generator g = new Generator(cfg, partition, budget);
    List<Outgoing> out = new ArrayList<>();
    for (long i = 0; !g.done(); i++) {
      out.add(g.next(startMs + i * 1_000 / perSecond));
    }
    return out;
  }

  @Test
  void sameSeedAndClockGiveTheSameBytes() {
    List<Outgoing> a = drive(CFG, 2, 5_000, 1_700_000_000_000L, 1_000);
    List<Outgoing> b = drive(CFG, 2, 5_000, 1_700_000_000_000L, 1_000);
    assertEquals(a.size(), b.size());
    for (int i = 0; i < a.size(); i++) {
      assertArrayEquals(a.get(i).value(), b.get(i).value());
    }
  }

  @Test
  void sendsExactlyTheBudgetEndingWithATick() {
    List<Outgoing> out = drive(CFG, 0, 10_000, 0, 1_000);
    assertEquals(10_000, out.size());
    assertEquals(Outgoing.Kind.TICK, out.get(out.size() - 1).kind());
    assertEquals(1, out.stream().filter(o -> o.kind() == Outgoing.Kind.TICK).count());
  }

  @Test
  void resendsFollowTheirOriginalWithinTheGap() {
    long start = 1_700_000_000_000L;
    List<Outgoing> out = drive(CFG, 1, 20_000, start, 1_000);
    Map<String, Long> firstSent = new HashMap<>();
    int resends = 0;
    for (int i = 0; i < out.size(); i++) {
      Outgoing o = out.get(i);
      long sentAt = start + i * 1_000L / 1_000;
      if (o.kind() == Outgoing.Kind.DATA) {
        firstSent.put(o.event().eventId(), sentAt);
      } else if (o.kind() == Outgoing.Kind.DUPLICATE) {
        resends++;
        Long first = firstSent.get(o.event().eventId());
        assertTrue(first != null && sentAt - first <= Rules.MAX_DUPLICATE_GAP_MS, o.event().eventId());
      }
    }
    assertTrue(resends > 500, "about 5% resends, got " + resends);
  }

  /** The generator's bookkeeping and the shared rules are written apart; they must agree. */
  @Test
  void expectationMatchesTheReferencePipeline() {
    Expectation exp = new Expectation();
    List<byte[]> all = new ArrayList<>();
    for (int p = 0; p < CFG.partitions(); p++) {
      for (Outgoing o : drive(CFG, p, 8_000, 1_700_000_000_000L, 500)) {
        exp.accept(o);
        all.add(o.value());
      }
    }
    ReferencePipeline.Result ref = ReferencePipeline.run(all);
    assertEquals(32_000, exp.records());
    assertEquals(ref.windows(), exp.windows());
    assertEquals(ref.late().size(), exp.late());
    assertEquals(ref.duplicates(), exp.duplicates());
    assertEquals(ref.ticks(), exp.ticks());
    assertTrue(exp.late() > 0 && exp.duplicates() > 0);
  }
}
