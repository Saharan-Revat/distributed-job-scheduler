package djs.worker;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanKind;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.sql.SQLException;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Deque;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Semaphore;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.CloseOptions;
import org.apache.kafka.clients.consumer.Consumer;
import org.apache.kafka.clients.consumer.ConsumerRebalanceListener;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.OffsetAndMetadata;
import org.apache.kafka.common.KafkaException;
import org.apache.kafka.common.TopicPartition;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/**
 * One priority level with its own consumer, its own thread and its own fixed number of slots.
 *
 * <p>Kafka tells the worker that a job may be ready. Postgres decides who runs it. Offsets are
 * committed only after the claim commits. From then on the database lease owns the job, so a long
 * job never holds back its partition.
 *
 * <p>The consumer may only be used by this lane's thread, and Kafka can only move partitions
 * between workers while that thread is polling. So a full lane keeps polling with its partitions
 * paused.
 */
final class Lane implements ConsumerRebalanceListener {
  private static final Logger log = LoggerFactory.getLogger(Lane.class);
  private static final Duration TICK = Duration.ofMillis(100);

  /** A message and its parsed form. */
  private record Read(JobMessage job, ConsumerRecord<byte[], byte[]> message) {}

  private final Worker worker;
  private final String topic;
  private final String name;
  private final int size;
  private final Semaphore slots;
  private final Consumer<byte[], byte[]> consumer;
  // Read from Kafka, not claimed yet.
  private final Deque<ConsumerRecord<byte[], byte[]>> pending = new ArrayDeque<>();
  private final Map<TopicPartition, OffsetAndMetadata> claimed = new HashMap<>();
  private long lastPoll = System.nanoTime();
  private long lastCommit = System.nanoTime();

  Lane(Worker worker, String topic, int size, Consumer<byte[], byte[]> consumer) {
    this.worker = worker;
    this.topic = topic;
    this.name = topic.substring(topic.lastIndexOf('.') + 1);
    this.size = size;
    this.slots = new Semaphore(size);
    this.consumer = consumer;
  }

  String name() {
    return name;
  }

  int size() {
    return size;
  }

  int busy() {
    return size - slots.availablePermits();
  }

  void run(CountDownLatch stop) throws InterruptedException {
    consumer.subscribe(List.of(topic), this);
    try {
      while (stop.getCount() > 0) {
        commitEverySecond();
        int free = slots.availablePermits(); // only this thread takes slots
        if (free == 0) {
          if (slots.tryAcquire(TICK.toMillis(), TimeUnit.MILLISECONDS)) {
            slots.release();
          }
          stayInGroup();
          continue;
        }
        if (pending.size() < free) {
          poll(pending.isEmpty() ? TICK : Duration.ZERO);
        } else {
          stayInGroup();
        }
        if (!pending.isEmpty()) {
          claimAndStart(free, stop);
        }
      }
    } finally {
      // Before waiting for running jobs: other workers can take the partitions at once.
      consumer.close(CloseOptions.timeout(Duration.ofSeconds(5)));
    }
  }

  private void poll(Duration timeout) {
    consumer.poll(timeout).forEach(pending::add);
    lastPoll = System.nanoTime();
  }

  /** Poll without taking more messages, so that rebalances are not held up. */
  private void stayInGroup() {
    if (System.nanoTime() - lastPoll < TICK.toNanos()) {
      return;
    }
    consumer.pause(consumer.assignment());
    // May still return messages from a partition that was assigned during this call.
    poll(Duration.ZERO);
    consumer.resume(consumer.paused());
  }

  /**
   * Start the waiting jobs. On any failure the messages stay pending, so their offsets are not
   * committed and nothing is lost.
   */
  private void claimAndStart(int free, CountDownLatch stop) throws InterruptedException {
    List<ConsumerRecord<byte[], byte[]>> batch = pending.stream().limit(free).toList();
    Map<UUID, Read> read = new LinkedHashMap<>(); // the same job can arrive twice
    List<DeadLetters.Unreadable> bad = new ArrayList<>();
    for (var message : batch) {
      try {
        JobMessage job = JobMessage.parse(message.value());
        read.put(job.jobId(), new Read(job, message));
      } catch (JobMessage.UnreadableMessage e) {
        bad.add(new DeadLetters.Unreadable(message, e.getMessage()));
      }
    }
    CrashPoint.at("worker.before_claim");
    if (!bad.isEmpty()) {
      log.atError()
          .addKeyValue("topic", topic)
          .addKeyValue("count", bad.size())
          .log("unreadable messages");
      if (!worker.deadLetters.send(bad)) {
        log.warn("dead-letter write failed; will retry");
        stop.await(1, TimeUnit.SECONDS);
        return;
      }
    }
    Instant before = Instant.now();
    List<Job> jobs;
    try {
      jobs = read.isEmpty() ? List.of() : worker.store.claim(List.copyOf(read.keySet()));
    } catch (SQLException e) {
      if (!Database.isTransient(e)) {
        throw new IllegalStateException("claim rejected", e);
      }
      log.atWarn().addKeyValue("error", e).log("claim failed; will retry");
      stop.await(1, TimeUnit.SECONDS);
      return;
    }
    if (!jobs.isEmpty()) {
      CrashPoint.at("worker.after_claim");
    }
    for (Job job : jobs) {
      slots.acquire(); // never waits: at most `free` jobs were claimed
      worker.start(job, reportClaim(job, read.get(job.id()), before), slots::release);
    }
    for (var message : batch) {
      pending.remove();
      claimed.put(
          new TopicPartition(message.topic(), message.partition()),
          new OffsetAndMetadata(message.offset() + 1));
    }
    if (jobs.size() < read.size()) {
      log.atInfo().addKeyValue("count", read.size() - jobs.size()).log("skipped jobs not waiting");
    }
  }

  /** A span that is already over, so it is sent even if this worker dies in the handler. */
  private Context reportClaim(Job job, Read read, Instant before) {
    Duration waited = Duration.between(read.job().enqueuedAt().toInstant(), Instant.now());
    long queueMs = Math.max(0, waited.toMillis());
    String reason = read.job().reason();
    worker.telemetry.queueTime.record(
        Math.max(0, waited.toNanos() / 1e9),
        Attributes.of(
            AttributeKey.stringKey("lane"),
            name,
            // Not the message's reason: after a crash, the first message may be delivered again.
            AttributeKey.booleanKey("first_attempt"),
            job.attempt() == 1));
    ConsumerRecord<byte[], byte[]> message = read.message();
    Span span =
        worker
            .telemetry
            .tracer
            .spanBuilder("job.claim")
            .setParent(Telemetry.contextOf(message.headers())) // the relay's job.publish span
            .setSpanKind(SpanKind.CONSUMER)
            .setStartTimestamp(before)
            .setAllAttributes(Telemetry.attributes(job, worker.store.workerId))
            .setAttribute("djs.reason", reason)
            .setAttribute("djs.queue.ms", queueMs)
            .setAttribute("messaging.system", "kafka")
            .setAttribute("messaging.destination.name", message.topic())
            .setAttribute(
                "messaging.destination.partition.id", Integer.toString(message.partition()))
            .setAttribute("messaging.kafka.offset", message.offset())
            .startSpan();
    Context context = Context.root().with(span);
    try (Scope scope = context.makeCurrent()) {
      Worker.fields(log.atInfo(), job)
          .addKeyValue("worker_id", worker.store.workerId)
          .addKeyValue("reason", reason)
          .addKeyValue("queue_ms", queueMs)
          .log("job claimed");
    } finally {
      span.end();
    }
    return context;
  }

  private void commitEverySecond() {
    if (claimed.isEmpty() || System.nanoTime() - lastCommit < 1_000_000_000L) {
      return;
    }
    lastCommit = System.nanoTime();
    Map<TopicPartition, OffsetAndMetadata> offsets = Map.copyOf(claimed);
    claimed.clear();
    consumer.commitAsync(
        offsets,
        (sent, error) -> { // runs on this thread, during a later poll
          if (error != null) {
            sent.forEach(
                (partition, offset) -> {
                  if (consumer.assignment().contains(partition)) {
                    claimed.putIfAbsent(partition, offset);
                  }
                });
          }
        });
  }

  @Override
  public void onPartitionsAssigned(Collection<TopicPartition> partitions) {}

  /** Another worker takes over. It must not start from messages this one has claimed. */
  @Override
  public void onPartitionsRevoked(Collection<TopicPartition> partitions) {
    Map<TopicPartition, OffsetAndMetadata> offsets = new HashMap<>(claimed);
    offsets.keySet().retainAll(partitions);
    if (!offsets.isEmpty()) {
      try {
        consumer.commitSync(offsets, Duration.ofSeconds(2));
      } catch (KafkaException e) {
        // The other worker sees these messages again and its claims are rejected.
        log.atInfo().addKeyValue("topic", topic).addKeyValue("error", e).log("offset not stored");
      }
    }
    forget(partitions);
  }

  @Override
  public void onPartitionsLost(Collection<TopicPartition> partitions) {
    forget(partitions);
  }

  private void forget(Collection<TopicPartition> partitions) {
    claimed.keySet().removeAll(partitions);
    pending.removeIf(m -> partitions.contains(new TopicPartition(m.topic(), m.partition())));
  }
}
