package djs.worker;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Future;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.producer.Producer;
import org.apache.kafka.clients.producer.ProducerRecord;
import org.apache.kafka.common.KafkaException;

/** Sends messages that cannot be parsed to the dead-letter topic. */
final class DeadLetters implements AutoCloseable {
  record Unreadable(ConsumerRecord<byte[], byte[]> message, String error) {}

  private static final String TOPIC = "jobs.dlq";
  private static final int RAW_LIMIT = 64 * 1024;

  private final Producer<byte[], byte[]> producer;

  DeadLetters(Producer<byte[], byte[]> producer) {
    this.producer = producer;
  }

  /** Blocks. True only if Kafka has acknowledged every message. */
  boolean send(List<Unreadable> bad) throws InterruptedException {
    try {
      List<Future<?>> sent = new ArrayList<>();
      for (Unreadable u : bad) {
        ProducerRecord<byte[], byte[]> letter = new ProducerRecord<>(TOPIC, body(u));
        letter.headers().add("schema-version", "1".getBytes(StandardCharsets.UTF_8));
        sent.add(producer.send(letter));
      }
      for (Future<?> f : sent) {
        f.get(); // bounded by delivery.timeout.ms
      }
      return true;
    } catch (ExecutionException | KafkaException e) {
      return false;
    }
  }

  static byte[] body(Unreadable u) {
    byte[] raw = u.message().value() == null ? new byte[0] : u.message().value();
    ObjectNode body = Json.MAPPER.createObjectNode();
    body.put("schema_version", 1);
    body.put("message_id", Ids.uuid7().toString());
    body.put("kind", "UNREADABLE");
    body.put("error_class", "UnreadableMessage");
    body.put("error", u.error().substring(0, Math.min(2000, u.error().length())));
    body.put("failed_at", OffsetDateTime.now(ZoneOffset.UTC).toString());
    body.putObject("source")
        .put("topic", u.message().topic())
        .put("partition", u.message().partition())
        .put("offset", u.message().offset());
    body.put("raw_base64", Arrays.copyOf(raw, Math.min(raw.length, RAW_LIMIT)));
    try {
      return Json.MAPPER.writeValueAsBytes(body);
    } catch (JsonProcessingException e) {
      throw new IllegalStateException(e);
    }
  }

  @Override
  public void close() {
    producer.close(java.time.Duration.ofSeconds(2));
  }
}
