package streamline.harness;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.sun.net.httpserver.HttpServer;
import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;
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

  /**
   * A replay of the whole range can finish before a planned kill is due. That
   * is a missed injection, recorded and rerun, not a failure of the run.
   */
  @Test
  void aReplayWithNoRunningWorkWhenTheKillIsDueIsAMiss() throws Exception {
    AtomicInteger activeQueries = new AtomicInteger();
    HttpServer ui = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
    ui.createContext("/", ex -> {
      String path = ex.getRequestURI().toString();
      String body = path.endsWith("/applications") ? "[{\"id\":\"app-1\"}]"
          : path.endsWith("status=active") && activeQueries.getAndIncrement() == 0 ? "[{\"stageId\":0}]" : "[]";
      byte[] b = body.getBytes(StandardCharsets.UTF_8);
      ex.sendResponseHeaders(200, b.length);
      ex.getResponseBody().write(b);
      ex.close();
    });
    ui.start();
    try {
      var t = new Chaos.Target("r", "t", "b", "f", "http://127.0.0.1:" + ui.getAddress().getPort());
      Map<String, Object> out = Chaos.inject("spark-executor-kill", t, 100);
      assertEquals(false, out.get("landed"), out.toString());
      assertEquals(Map.of(), out.get("proof"), out.toString());
    } finally {
      ui.stop(0);
    }
  }
}
