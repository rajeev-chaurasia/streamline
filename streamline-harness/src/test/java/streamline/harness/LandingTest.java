package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;

import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.List;
import java.util.Map;
import org.junit.jupiter.api.Test;

/** The shapes here are the APIs' own; the engine tests feed live responses through the same code. */
class LandingTest {
  static final ObjectMapper JSON = new ObjectMapper();

  @Test
  void anExecutorRemovedBeforeTheInjectionDoesNotCount() throws Exception {
    var executors = JSON.readTree("""
        [{"id": "driver", "isActive": true},
         {"id": "1", "isActive": false, "removeTime": "2026-11-30T10:00:05.000GMT", "removeReason": "pod deleted"},
         {"id": "2", "isActive": false, "removeTime": "2026-11-30T09:59:00.000GMT"},
         {"id": "3", "isActive": true}]""");
    var stages = JSON.readTree("[{\"numFailedTasks\": 2}, {\"numFailedTasks\": 0}]");
    long injected = Landing.sparkTime("2026-11-30T10:00:00.000GMT");
    assertEquals(Map.of("executors_removed", 1L, "failed_tasks", 2L), Landing.spark(executors, stages, injected));
  }

  @Test
  void aRestoreAfterAJobManagerKillCountsAsARestart() throws Exception {
    var exceptions = JSON.readTree("{\"exceptionHistory\": {\"entries\": []}}");
    var checkpoints = JSON.readTree("""
        {"latest": {"restored": {"restore_timestamp": 2000}, "failed": null},
         "history": [{"status": "COMPLETED", "trigger_timestamp": 2500}]}""");
    Map<String, Object> m = Landing.flink(exceptions, checkpoints, 1000);
    assertEquals(1L, m.get("restarts_after_injection"));
    assertEquals(0L, m.get("failed_checkpoints_after_injection"));
    assertEquals(0L, Landing.flink(exceptions, checkpoints, 3000).get("restarts_after_injection"));
  }

  @Test
  void aFailedCheckpointIsCountedOnlyAfterTheInjection() throws Exception {
    var checkpoints = JSON.readTree("""
        {"latest": {"restored": null},
         "history": [{"status": "FAILED", "trigger_timestamp": 900}, {"status": "FAILED", "trigger_timestamp": 1100}]}""");
    var exceptions = JSON.readTree("{\"exceptionHistory\": {\"entries\": [{\"timestamp\": 1200}]}}");
    Map<String, Object> m = Landing.flink(exceptions, checkpoints, 1000);
    assertEquals(1L, m.get("failed_checkpoints_after_injection"));
    assertEquals(1L, m.get("restarts_after_injection"));
  }

  @Test
  void leaderMovesIsrShrinksAndControllerChangesAreCounted() {
    var before = Map.of(0, new Landing.PartitionState(1, List.of(1, 2, 3)),
        1, new Landing.PartitionState(2, List.of(2, 3, 1)));
    var quiet = Map.of(0, new Landing.PartitionState(1, List.of(1, 2, 3)),
        1, new Landing.PartitionState(2, List.of(2, 3, 1)));
    var hit = Map.of(0, new Landing.PartitionState(2, List.of(2, 3)),
        1, new Landing.PartitionState(2, List.of(2, 3)));
    assertEquals(0L, Landing.kafka(before, List.of(quiet), 1, List.of(1)).get("leader_or_isr_changes"));
    Map<String, Object> m = Landing.kafka(before, List.of(quiet, hit), 1, List.of(1, 2));
    assertEquals(2L, m.get("leader_or_isr_changes"));
    assertEquals(1L, m.get("controller_changes"));
  }
}
