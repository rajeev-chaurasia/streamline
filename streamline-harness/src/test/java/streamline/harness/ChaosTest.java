package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

class ChaosTest {
  @Test
  void everyKindHasACategoryAndAProof() {
    assertEquals(Chaos.PROOF.keySet(), Chaos.CATEGORY.keySet());
    assertEquals(3, Chaos.CATEGORY.values().stream().distinct().count());
  }

  @Test
  void aKindCountsOnlyWithEveryPieceOfItsProof() {
    assertTrue(Chaos.landed("spark-executor-kill", Map.of("executors_removed", 1L, "failed_tasks", 3L)));
    assertFalse(Chaos.landed("spark-executor-kill", Map.of("executors_removed", 1L, "failed_tasks", 0L)));
    assertFalse(Chaos.landed("checkpoint-storage-cutoff", Map.of("restarts_after_injection", 1L)));
    assertFalse(Chaos.landed("kraft-controller-kill", Map.of()));
  }

  @Test
  void theBrokerToKillIsTheOneLeadingMostPartitions() {
    var p = Map.of(0, new Landing.PartitionState(2, List.of(2, 0, 1)), 1, new Landing.PartitionState(2, List.of(2, 1, 0)),
        2, new Landing.PartitionState(0, List.of(0, 1, 2)));
    assertEquals(2, Chaos.mostLeaders(p));
  }
}
