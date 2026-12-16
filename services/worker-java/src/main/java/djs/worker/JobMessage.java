package djs.worker;

import com.fasterxml.jackson.databind.JsonNode;
import java.io.IOException;
import java.time.OffsetDateTime;
import java.time.format.DateTimeParseException;
import java.util.Set;
import java.util.UUID;
import java.util.regex.Pattern;

/** Java view of contracts/job-message.v1.schema.json. Unknown fields are ignored. */
record JobMessage(
    UUID messageId,
    UUID jobId,
    String jobType,
    String runtime,
    String priority,
    String reason,
    OffsetDateTime enqueuedAt) {

  static final class UnreadableMessage extends Exception {
    private static final long serialVersionUID = 1;

    UnreadableMessage(String message) {
      super(message);
    }
  }

  // UUID.fromString also accepts short forms such as "1-1-1-1-1".
  private static final Pattern UUID_FORM =
      Pattern.compile("[0-9a-fA-F]{8}(-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}");

  static JobMessage parse(byte[] value) throws UnreadableMessage {
    JsonNode body;
    try {
      body = Json.MAPPER.readTree(value == null ? new byte[0] : value);
    } catch (IOException e) {
      throw new UnreadableMessage("not valid JSON: " + e.getMessage());
    }
    if (!body.isObject()) {
      throw new UnreadableMessage("not a JSON object");
    }
    JsonNode version = body.path("schema_version");
    if (!version.isIntegralNumber() || version.asLong() != 1) {
      throw new UnreadableMessage("schema_version: expected 1");
    }
    String jobType = text(body, "job_type");
    if (jobType.isEmpty() || jobType.length() > 100) {
      throw new UnreadableMessage("job_type: expected 1 to 100 characters");
    }
    OffsetDateTime enqueuedAt;
    try {
      enqueuedAt = OffsetDateTime.parse(text(body, "enqueued_at"));
    } catch (DateTimeParseException e) {
      throw new UnreadableMessage("enqueued_at: expected a time with a timezone");
    }
    return new JobMessage(
        uuid(body, "message_id"),
        uuid(body, "job_id"),
        jobType,
        oneOf(body, "runtime", Set.of("python", "java")),
        oneOf(body, "priority", Set.of("high", "normal", "low")),
        oneOf(body, "reason", Set.of("SUBMIT", "RETRY", "RECOVERY", "REQUEUE")),
        enqueuedAt);
  }

  private static String text(JsonNode body, String field) throws UnreadableMessage {
    JsonNode value = body.path(field);
    if (!value.isTextual()) {
      throw new UnreadableMessage(field + ": expected a string");
    }
    return value.textValue();
  }

  private static UUID uuid(JsonNode body, String field) throws UnreadableMessage {
    String value = text(body, field);
    if (!UUID_FORM.matcher(value).matches()) {
      throw new UnreadableMessage(field + ": expected a UUID");
    }
    return UUID.fromString(value);
  }

  private static String oneOf(JsonNode body, String field, Set<String> allowed)
      throws UnreadableMessage {
    String value = text(body, field);
    if (!allowed.contains(value)) {
      throw new UnreadableMessage(field + ": unexpected value");
    }
    return value;
  }
}
