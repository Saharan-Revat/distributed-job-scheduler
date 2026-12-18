package djs.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Job handlers. They return effects instead of writing them, so that the worker can commit the
 * effects together with the job's completion.
 *
 * <p>Each runs on its own virtual thread and is interrupted if its job is cancelled or taken over.
 */
final class Handlers {
  /** Trying again cannot help. */
  static final class InvalidPayload extends Exception {
    private static final long serialVersionUID = 1;

    InvalidPayload(String message) {
      super(message);
    }
  }

  static final class UnknownJobType extends Exception {
    private static final long serialVersionUID = 1;

    UnknownJobType(String type) {
      super("no handler for job type " + type);
    }
  }

  @FunctionalInterface
  interface Handler {
    List<Effect> run(Job job, JsonNode payload) throws Exception;
  }

  static final Map<String, Handler> BY_TYPE =
      Map.of("invoice.settle", Handlers::settleInvoice, "bench.java", Handlers::bench);

  private Handlers() {}

  static List<Effect> run(Job job) throws Exception {
    Handler handler = BY_TYPE.get(job.type());
    if (handler == null) {
      // Retryable: during a rollout a newer worker may know this type.
      throw new UnknownJobType(job.type());
    }
    JsonNode payload;
    try {
      payload = Json.MAPPER.readTree(job.payload());
    } catch (JsonProcessingException e) {
      throw new InvalidPayload("payload: " + e.getOriginalMessage());
    }
    return handler.run(job, payload);
  }

  /** Unknown errors are retried: a wasted attempt costs less than a lost job. */
  static boolean isRetryable(Throwable error) {
    return !(error instanceof InvalidPayload);
  }

  private static List<Effect> settleInvoice(Job job, JsonNode payload) throws InvalidPayload {
    JsonNode invoice = payload.path("invoice");
    if (!invoice.isTextual()
        || invoice.textValue().isEmpty()
        || invoice.textValue().length() > 100) {
      throw new InvalidPayload("invoice: expected 1 to 100 characters");
    }
    JsonNode amount = payload.path("amount");
    if (!amount.isIntegralNumber() || !amount.canConvertToLong() || amount.longValue() <= 0) {
      throw new InvalidPayload("amount: expected a whole number above 0");
    }
    return List.of(new Effect("settle:" + invoice.textValue(), amount.longValue()));
  }

  private static List<Effect> bench(Job job, JsonNode payload) throws Exception {
    double workMs = number(payload, "work_ms", 10, 600_000);
    double failAttempts = number(payload, "fail_attempts", 0, Integer.MAX_VALUE);
    int allocMb = (int) number(payload, "alloc_mb", 0, 4096);
    // Written, so the memory is really used. More than the heap ends the worker, like a crash.
    byte[][] held = new byte[allocMb][];
    for (int i = 0; i < allocMb; i++) {
      held[i] = new byte[1 << 20];
      java.util.Arrays.fill(held[i], (byte) 1);
    }
    Thread.sleep(Duration.ofNanos((long) (workMs * 1e6)));
    if (held.length > 0 && held[held.length - 1][0] != 1) {
      throw new IllegalStateException("unreachable; keeps the memory in use until here");
    }
    if (job.attempt() <= failAttempts) {
      throw new IllegalStateException(
          "planned failure %d of %.0f".formatted(job.attempt(), failAttempts));
    }
    return List.of(new Effect("bench", 1));
  }

  private static double number(JsonNode payload, String field, double fallback, double max)
      throws InvalidPayload {
    JsonNode value = payload.path(field);
    if (value.isMissingNode()) {
      return fallback;
    }
    if (!value.isNumber() || value.doubleValue() < 0 || value.doubleValue() > max) {
      throw new InvalidPayload("%s: expected a number from 0 to %.0f".formatted(field, max));
    }
    return value.doubleValue();
  }
}
