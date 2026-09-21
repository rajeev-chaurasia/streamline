package streamline.harness;

import com.fasterxml.jackson.databind.JsonNode;
import java.time.ZonedDateTime;
import java.time.format.DateTimeFormatter;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * Decides from a system's own records whether an injected fault hit live
 * work. A kill that fires after a replay finished, or between checkpoints
 * when the kind needs one in flight, leaves nothing in these records, and
 * such a run is rerun rather than counted.
 */
public final class Landing {
  private static final DateTimeFormatter SPARK_TIME = DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSz");

  private Landing() {}

  /**
   * From Spark's REST API: executors removed at or after the injection, and
   * tasks that failed in any stage of the application.
   *
   * @param allExecutors {@code /api/v1/applications/{id}/allexecutors}
   * @param stages {@code /api/v1/applications/{id}/stages}
   */
  public static Map<String, Object> spark(JsonNode allExecutors, JsonNode stages, long injectedAtMs) {
    long removed = 0;
    for (JsonNode e : allExecutors) {
      if (!"driver".equals(e.path("id").asText()) && !e.path("isActive").asBoolean(true)
          && e.hasNonNull("removeTime") && sparkTime(e.get("removeTime").asText()) >= injectedAtMs) {
        removed++;
      }
    }
    long failed = 0;
    for (JsonNode s : stages) {
      failed += s.path("numFailedTasks").asLong(0);
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("executors_removed", removed);
    m.put("failed_tasks", failed);
    return m;
  }

  static long sparkTime(String text) {
    return ZonedDateTime.parse(text, SPARK_TIME).toInstant().toEpochMilli();
  }

  /**
   * From Flink's REST API: failures recorded at or after the injection, a
   * restore from a checkpoint taken after it started, and checkpoints that
   * failed after it. A JobManager that was killed loses its exception
   * history, so a restore after the injection also counts as a restart.
   *
   * @param exceptions {@code /jobs/{id}/exceptions}
   * @param checkpoints {@code /jobs/{id}/checkpoints}
   */
  public static Map<String, Object> flink(JsonNode exceptions, JsonNode checkpoints, long injectedAtMs) {
    long failures = 0;
    for (JsonNode e : exceptions.path("exceptionHistory").path("entries")) {
      if (e.path("timestamp").asLong(0) >= injectedAtMs) {
        failures++;
      }
    }
    JsonNode restored = checkpoints.path("latest").path("restored");
    boolean restoredAfter = !restored.isMissingNode() && !restored.isNull()
        && restored.path("restore_timestamp").asLong(0) >= injectedAtMs;
    long failedCheckpoints = 0;
    for (JsonNode c : checkpoints.path("history")) {
      if ("FAILED".equals(c.path("status").asText()) && c.path("trigger_timestamp").asLong(0) >= injectedAtMs) {
        failedCheckpoints++;
      }
    }
    JsonNode lastFailed = checkpoints.path("latest").path("failed");
    if (failedCheckpoints == 0 && lastFailed.path("failure_timestamp").asLong(0) >= injectedAtMs) {
      failedCheckpoints = 1;
    }
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("failures_after_injection", failures);
    m.put("restored_after_injection", restoredAfter);
    m.put("restarts_after_injection", Math.max(failures, restoredAfter ? 1 : 0));
    m.put("failed_checkpoints_after_injection", failedCheckpoints);
    return m;
  }

  /** One partition's leader and in-sync replicas at one moment. */
  public record PartitionState(int leader, List<Integer> isr) {}

  /**
   * Partitions whose leader moved or whose ISR shrank, compared with the
   * state just before the injection, over samples taken while it lasted.
   */
  public static Map<String, Object> kafka(Map<Integer, PartitionState> before,
      List<Map<Integer, PartitionState>> during, int controllerBefore, List<Integer> controllersDuring) {
    long changes = 0;
    for (Map<Integer, PartitionState> sample : during) {
      for (var e : sample.entrySet()) {
        PartitionState b = before.get(e.getKey());
        if (b != null && (b.leader() != e.getValue().leader() || e.getValue().isr().size() < b.isr().size())) {
          changes++;
        }
      }
    }
    long controllerChanges = controllersDuring.stream().filter(c -> !Objects.equals(c, controllerBefore)).count();
    Map<String, Object> m = new LinkedHashMap<>();
    m.put("leader_or_isr_changes", changes);
    m.put("controller_changes", controllerChanges);
    m.put("samples", during.size());
    return m;
  }
}
