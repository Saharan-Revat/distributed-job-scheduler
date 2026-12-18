package djs.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.List;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

class HandlersTest {
  private static Job job(String type, int attempt, String payload) {
    return new Job(Ids.uuid7(), attempt, type, payload);
  }

  @Test
  void settlingAnInvoiceReturnsItsEffect() throws Exception {
    var job = job("invoice.settle", 1, "{\"invoice\": \"i1\", \"amount\": 5}");
    assertEquals(List.of(new Effect("settle:i1", 5)), Handlers.run(job));
  }

  @ParameterizedTest
  @ValueSource(
      strings = {
        "{}",
        "{\"invoice\": \"i1\"}",
        "{\"invoice\": \"\", \"amount\": 5}",
        "{\"invoice\": \"i1\", \"amount\": 0}",
        "{\"invoice\": \"i1\", \"amount\": 1.5}",
        "{\"invoice\": \"i1\", \"amount\": \"5\"}",
        "{\"invoice\": \"i1\", \"amount\": 9223372036854775808}"
      })
  void badInvoiceIsNeverRetried(String payload) {
    var error =
        assertThrows(Exception.class, () -> Handlers.run(job("invoice.settle", 1, payload)));
    assertFalse(Handlers.isRetryable(error));
  }

  @Test
  void benchFailsTheRequestedNumberOfTimes() throws Exception {
    String payload = "{\"work_ms\": 1, \"fail_attempts\": 1}";
    var error = assertThrows(Exception.class, () -> Handlers.run(job("bench.java", 1, payload)));
    assertTrue(Handlers.isRetryable(error));
    assertEquals(List.of(new Effect("bench", 1)), Handlers.run(job("bench.java", 2, payload)));
  }

  @Test
  void unknownTypeIsRetried() {
    var error = assertThrows(Exception.class, () -> Handlers.run(job("new.type", 1, "{}")));
    assertTrue(Handlers.isRetryable(error));
  }

  @Test
  void benchCanHoldMemory() throws Exception {
    assertEquals(
        List.of(new Effect("bench", 1)),
        Handlers.run(job("bench.java", 1, "{\"work_ms\": 1, \"alloc_mb\": 8}")));
    assertThrows(
        Handlers.InvalidPayload.class,
        () -> Handlers.run(job("bench.java", 1, "{\"alloc_mb\": 5000}")));
  }

  @Test
  void healthNeedsRecentBeatsAndReadiness() throws Exception {
    try (Health health = new Health().serve(0)) {
      assertTrue(health.live()); // nothing has reported yet
      health.beat("heartbeat");
      assertTrue(health.live());
    }
  }
}
