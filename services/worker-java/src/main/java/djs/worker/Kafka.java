package djs.worker;

import java.util.Map;
import java.util.Properties;
import org.apache.kafka.clients.consumer.CooperativeStickyAssignor;
import org.apache.kafka.clients.consumer.KafkaConsumer;
import org.apache.kafka.clients.producer.KafkaProducer;
import org.apache.kafka.common.serialization.ByteArrayDeserializer;
import org.apache.kafka.common.serialization.ByteArraySerializer;

final class Kafka {
  private Kafka() {}

  static KafkaConsumer<byte[], byte[]> consumer(Settings s, String lane, int slots) {
    Properties p = base(s);
    p.putAll(
        Map.of(
            "group.id", "djs-worker-java-" + lane, // so lanes rebalance on their own
            "auto.offset.reset", "earliest",
            "enable.auto.commit", "false", // committed by hand, after the claim
            "allow.auto.create.topics", "false",
            "partition.assignment.strategy", CooperativeStickyAssignor.class.getName(),
            "fetch.max.wait.ms", "50",
            "max.poll.records", Integer.toString(slots),
            // A killed worker keeps its partitions until this runs out, and jobs sent to
            // them wait. The default is 45 seconds; 6 is the lowest Kafka allows.
            "session.timeout.ms", "6000",
            "heartbeat.interval.ms", "2000"));
    return new KafkaConsumer<>(p, new ByteArrayDeserializer(), new ByteArrayDeserializer());
  }

  static KafkaProducer<byte[], byte[]> producer(Settings s) {
    int timeout = s.kafkaDeliveryTimeoutMs();
    Properties p = base(s);
    p.putAll(
        Map.of(
            "acks",
            "all",
            "enable.idempotence",
            "true",
            "linger.ms",
            "0",
            "delivery.timeout.ms",
            Integer.toString(timeout),
            "max.block.ms",
            Integer.toString(timeout),
            "request.timeout.ms",
            Integer.toString(Math.min(5000, timeout))));
    return new KafkaProducer<>(p, new ByteArraySerializer(), new ByteArraySerializer());
  }

  private static Properties base(Settings s) {
    Properties p = new Properties();
    p.put("bootstrap.servers", s.kafkaBootstrap());
    p.put("reconnect.backoff.ms", "250"); // fewer log lines while Kafka is down
    p.put("reconnect.backoff.max.ms", "2000");
    return p;
  }
}
