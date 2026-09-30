package streamline.harness;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.kafka.clients.admin.Admin;

/**
 * Injects one fault into a running run and reports whether it landed and
 * when the system recovered, judged only from outside: Kubernetes for the
 * kill, and Spark's REST API, Flink's REST API and the Kafka admin API for
 * the evidence. Pods are killed without a grace period, as a node loss would
 * kill them.
 */
public final class Chaos {
  /** What each kind must show to count, mirrored independently in the evidence validator. */
  static final Map<String, Map<String, Long>> PROOF = Map.of(
      "spark-executor-kill", Map.of("executors_removed", 1L, "failed_tasks", 1L),
      "flink-taskmanager-kill", Map.of("restarts_after_injection", 1L),
      "flink-jobmanager-kill", Map.of("restarts_after_injection", 1L),
      "taskmanager-kill-in-checkpoint", Map.of("restarts_after_injection", 1L, "failed_checkpoints_after_injection", 1L),
      "checkpoint-storage-cutoff", Map.of("restarts_after_injection", 1L, "failed_checkpoints_after_injection", 1L),
      "kafka-broker-kill", Map.of("leader_or_isr_changes", 1L),
      "kafka-broker-isolation", Map.of("leader_or_isr_changes", 1L),
      "kraft-controller-kill", Map.of("controller_changes", 1L));

  static final Map<String, String> CATEGORY = Map.of(
      "spark-executor-kill", "executor", "flink-taskmanager-kill", "executor",
      "flink-jobmanager-kill", "checkpoint", "taskmanager-kill-in-checkpoint", "checkpoint",
      "checkpoint-storage-cutoff", "checkpoint",
      "kafka-broker-kill", "kafka", "kafka-broker-isolation", "kafka", "kraft-controller-kill", "kafka");

  private static final ObjectMapper JSON = new ObjectMapper();
  private static final HttpClient HTTP = HttpClient.newBuilder().connectTimeout(Duration.ofSeconds(5)).build();
  private static final String NS = "streamline";

  public record Target(String run, String topic, String bootstrap, String flinkRest, String sparkUi) {}

  private Chaos() {}

  public static boolean landed(String kind, Map<String, Object> proof) {
    for (var need : PROOF.get(kind).entrySet()) {
      Object v = proof.get(need.getKey());
      if (!(v instanceof Number n) || n.longValue() < need.getValue()) {
        return false;
      }
    }
    return true;
  }

  /** Waits {@code delayMs}, injects, gathers proof, waits for recovery, and describes it all. */
  public static Map<String, Object> inject(String kind, Target t, long delayMs) throws Exception {
    if (!PROOF.containsKey(kind)) {
      throw new IllegalArgumentException("unknown fault kind " + kind + "; known: " + PROOF.keySet());
    }
    boolean replay = kind.equals("spark-executor-kill");
    // A replay runs for about a minute once its tasks start, sometimes less,
    // so its delay counts from the first running stage, not from launch.
    if (!replay) {
      Thread.sleep(delayMs);
    }
    Map<String, Object> out = new LinkedHashMap<>();
    out.put("kind", kind);
    out.put("category", CATEGORY.get(kind));
    Map<String, Object> proof = switch (CATEGORY.get(kind)) {
      case "kafka" -> kafka(kind, t, out);
      default -> replay ? spark(t, delayMs, out) : flink(kind, t, out);
    };
    out.put("proof", proof);
    out.put("landed", landed(kind, proof));
    return out;
  }

  private static Map<String, Object> spark(Target t, long delayMs, Map<String, Object> out) throws Exception {
    String app = waitFor(Duration.ofMinutes(5), () -> {
      JsonNode apps = get(t.sparkUi() + "/api/v1/applications");
      return apps != null && apps.size() > 0 ? apps.get(0).get("id").asText() : null;
    });
    String base = t.sparkUi() + "/api/v1/applications/" + app;
    // An executor killed while no task runs proves nothing; wait for work.
    waitFor(Duration.ofMinutes(10), () -> {
      JsonNode active = get(base + "/stages?status=active");
      return active != null && active.size() > 0 ? true : null;
    });
    Thread.sleep(delayMs);
    JsonNode active = get(base + "/stages?status=active");
    if (active == null || active.size() == 0) {
      return Map.of();
    }
    List<String> executors = pods("spark-role=executor,spark-app-selector=" + app);
    if (executors.isEmpty()) {
      throw new IllegalStateException("no executor pods for " + app);
    }
    long injected = kill(executors.get(0), out);
    out.put("fault_ended_at_ms", injected);
    // Spark marks the executor removed and the lost tasks failed within
    // seconds; read the records while the driver is still up.
    Map<String, Object> proof = Map.of();
    long deadline = System.currentTimeMillis() + 120_000;
    while (System.currentTimeMillis() < deadline) {
      JsonNode all = get(base + "/allexecutors");
      JsonNode stages = get(base + "/stages");
      if (all == null || stages == null) {
        break;
      }
      proof = Landing.spark(all, stages, injected);
      if (landed("spark-executor-kill", proof)) {
        break;
      }
      Thread.sleep(2_000);
    }
    // Recovery for the replay is the application finishing; the run script
    // records that from the driver's exit.
    return proof;
  }

  private static Map<String, Object> flink(String kind, Target t, Map<String, Object> out) throws Exception {
    String job = waitFor(Duration.ofMinutes(5), () -> {
      JsonNode jobs = get(t.flinkRest() + "/jobs");
      if (jobs == null) {
        return null;
      }
      for (JsonNode j : jobs.path("jobs")) {
        if ("RUNNING".equals(j.path("status").asText())) {
          return j.get("id").asText();
        }
      }
      return null;
    });
    String base = t.flinkRest() + "/jobs/" + job;
    long injected;
    switch (kind) {
      case "flink-taskmanager-kill" -> injected = kill(pods("component=taskmanager,app=stream-" + t.run()).get(0), out);
      case "flink-jobmanager-kill" -> injected = kill(pods("component=jobmanager,app=stream-" + t.run()).get(0), out);
      case "taskmanager-kill-in-checkpoint" -> {
        // Fire inside a checkpoint: between one checkpoint's barrier and its
        // Iceberg commit is the gap this kind exists to hit.
        waitFor(Duration.ofMinutes(2), () -> {
          JsonNode c = get(base + "/checkpoints");
          return c != null && c.path("counts").path("in_progress").asInt() > 0 ? true : null;
        });
        injected = kill(pods("component=taskmanager,app=stream-" + t.run()).get(0), out);
      }
      case "checkpoint-storage-cutoff" -> {
        injected = System.currentTimeMillis();
        out.put("injected_at_ms", injected);
        out.put("target", "egress of stream-" + t.run() + " taskmanagers outside the cluster");
        // Lets in-cluster traffic through and cuts everything else, which is
        // the lake bucket: checkpoints time out and the sinks cannot write.
        kubectlApply("""
            apiVersion: networking.k8s.io/v1
            kind: NetworkPolicy
            metadata: {name: cutoff-%1$s, namespace: streamline}
            spec:
              podSelector: {matchLabels: {app: stream-%1$s, component: taskmanager}}
              policyTypes: [Egress]
              egress:
                - to: [{ipBlock: {cidr: 10.0.0.0/8}}]
            """.formatted(t.run()));
        Thread.sleep(150_000);
        kubectl("delete", "networkpolicy", "cutoff-" + t.run());
      }
      default -> throw new IllegalArgumentException(kind);
    }
    out.put("fault_ended_at_ms", System.currentTimeMillis());
    long faultEnd = (Long) out.get("fault_ended_at_ms");
    // Recovered once the job runs and has completed a checkpoint triggered
    // after the fault ended: from then on, new data reaches Iceberg again.
    waitFor(Duration.ofMinutes(15), () -> {
      JsonNode c = get(base + "/checkpoints");
      long completed = c == null ? 0 : c.path("latest").path("completed").path("trigger_timestamp").asLong(0);
      return completed > faultEnd ? true : null;
    });
    out.put("recovered_at_ms", System.currentTimeMillis());
    return Landing.flink(get(base + "/exceptions?maxExceptions=100"), get(base + "/checkpoints"), injected);
  }

  private static Map<String, Object> kafka(String kind, Target t, Map<String, Object> out) throws Exception {
    try (Admin admin = Admin.create(Map.of("bootstrap.servers", t.bootstrap()))) {
      Map<Integer, Landing.PartitionState> before = partitions(admin, t.topic());
      int controllerBefore = admin.describeMetadataQuorum().quorumInfo().get().leaderId();
      String victim = switch (kind) {
        case "kraft-controller-kill" -> "kafka-dual-" + controllerBefore;
        default -> "kafka-dual-" + mostLeaders(before);
      };
      long injected;
      if (kind.equals("kafka-broker-isolation")) {
        injected = System.currentTimeMillis();
        out.put("injected_at_ms", injected);
        out.put("target", victim);
        kubectlApply("""
            apiVersion: networking.k8s.io/v1
            kind: NetworkPolicy
            metadata: {name: isolate-%1$s, namespace: streamline}
            spec:
              podSelector: {matchLabels: {strimzi.io/pod-name: %1$s}}
              policyTypes: [Ingress, Egress]
            """.formatted(victim));
      } else {
        injected = kill(victim, out);
      }
      List<Map<Integer, Landing.PartitionState>> during = new ArrayList<>();
      List<Integer> controllers = new ArrayList<>();
      for (int i = 0; i < 60; i++) {
        Thread.sleep(1_000);
        try {
          during.add(partitions(admin, t.topic()));
          controllers.add(admin.describeMetadataQuorum().quorumInfo().get().leaderId());
        } catch (Exception e) {
          // A sample lost while the cluster re-elects is not evidence either way.
        }
      }
      if (kind.equals("kafka-broker-isolation")) {
        kubectl("delete", "networkpolicy", "isolate-" + victim);
      }
      out.put("fault_ended_at_ms", System.currentTimeMillis());
      // Recovered once every partition is back to a full ISR.
      waitFor(Duration.ofMinutes(15), () -> {
        Map<Integer, Landing.PartitionState> now = partitions(admin, t.topic());
        return now.values().stream().allMatch(p -> p.isr().size() == 3) ? true : null;
      });
      out.put("recovered_at_ms", System.currentTimeMillis());
      return Landing.kafka(before, during, controllerBefore, controllers);
    }
  }

  static int mostLeaders(Map<Integer, Landing.PartitionState> partitions) {
    Map<Integer, Integer> counts = new HashMap<>();
    partitions.values().forEach(p -> counts.merge(p.leader(), 1, Integer::sum));
    return counts.entrySet().stream().max(Map.Entry.comparingByValue()).orElseThrow().getKey();
  }

  private static Map<Integer, Landing.PartitionState> partitions(Admin admin, String topic) throws Exception {
    Map<Integer, Landing.PartitionState> m = new HashMap<>();
    for (var p : admin.describeTopics(List.of(topic)).allTopicNames().get().get(topic).partitions()) {
      m.put(p.partition(), new Landing.PartitionState(p.leader() == null ? -1 : p.leader().id(),
          p.isr().stream().map(n -> n.id()).toList()));
    }
    return m;
  }

  private static long kill(String pod, Map<String, Object> out) throws Exception {
    long at = System.currentTimeMillis();
    kubectl("delete", "pod", pod, "--grace-period=0", "--force", "--wait=false");
    out.put("injected_at_ms", at);
    out.put("target", pod);
    return at;
  }

  private static List<String> pods(String selector) throws Exception {
    String names = kubectl("get", "pods", "-l", selector, "--field-selector=status.phase=Running",
        "-o", "jsonpath={.items[*].metadata.name}");
    return names.isBlank() ? List.of() : List.of(names.trim().split("\\s+"));
  }

  private static String kubectl(String... args) throws Exception {
    List<String> cmd = new ArrayList<>(List.of("kubectl", "-n", NS));
    cmd.addAll(List.of(args));
    Process p = new ProcessBuilder(cmd).redirectErrorStream(true).start();
    String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (p.waitFor() != 0) {
      throw new IllegalStateException(String.join(" ", cmd) + " failed: " + output);
    }
    return output;
  }

  private static void kubectlApply(String yaml) throws Exception {
    Process p = new ProcessBuilder("kubectl", "apply", "-f", "-").redirectErrorStream(true).start();
    p.getOutputStream().write(yaml.getBytes(StandardCharsets.UTF_8));
    p.getOutputStream().close();
    String output = new String(p.getInputStream().readAllBytes(), StandardCharsets.UTF_8);
    if (p.waitFor() != 0) {
      throw new IllegalStateException("kubectl apply failed: " + output);
    }
  }

  /** GET as JSON, or null while the endpoint is down, as it is during a restart. */
  private static JsonNode get(String url) {
    try {
      HttpResponse<String> r = HTTP.send(HttpRequest.newBuilder(URI.create(url)).timeout(Duration.ofSeconds(10)).build(),
          HttpResponse.BodyHandlers.ofString());
      return r.statusCode() == 200 ? JSON.readTree(r.body()) : null;
    } catch (IOException e) {
      return null;
    } catch (InterruptedException e) {
      Thread.currentThread().interrupt();
      return null;
    }
  }

  interface Probe<T> {
    T check() throws Exception;
  }

  private static <T> T waitFor(Duration limit, Probe<T> probe) throws Exception {
    long deadline = System.currentTimeMillis() + limit.toMillis();
    while (true) {
      T v = probe.check();
      if (v != null) {
        return v;
      }
      if (System.currentTimeMillis() > deadline) {
        throw new IllegalStateException("gave up after " + limit);
      }
      Thread.sleep(1_000);
    }
  }
}
