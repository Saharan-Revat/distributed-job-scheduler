package djs.worker;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.apache.kafka.clients.consumer.ConsumerRecord;
import org.apache.kafka.clients.consumer.MockConsumer;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Test;

/**
 * Behavior that needs a fault at an exact moment, with a stand-in for the database. The real
 * database, Kafka and process kills are covered by tests/crash.
 */
class WorkerTest {
  private static final Settings SETTINGS = Settings.from(Map.of());
  private static final String TOPIC = "jobs.java.normal";

  /** Records what the worker writes. Subclasses decide what goes wrong. */
  private static class FakeStore extends JobStore {
    final List<String> writes = new ArrayList<>();

    FakeStore() {
      super(null, "w1", SETTINGS);
    }

    @Override
    synchronized boolean succeed(Job job, OffsetDateTime startedAt, List<Effect> effects)
        throws SQLException {
      writes.add("succeed");
      return true;
    }

    @Override
    synchronized String fail(Job job, OffsetDateTime startedAt, Throwable error, boolean retryable)
        throws SQLException {
      writes.add("fail " + error.getClass().getSimpleName() + " " + retryable);
      return "RETRY_WAIT";
    }
  }

  private static Worker worker(JobStore store) {
    Heartbeat none =
        new Heartbeat() {
          @Override
          public void beat() {}

          @Override
          public void remove() {}
        };
    return new Worker(store, null, none, SETTINGS);
  }

  private static void runOne(JobStore store, String payload) throws InterruptedException {
    CountDownLatch done = new CountDownLatch(1);
    worker(store).start(new Job(Ids.uuid7(), 1, "bench.java", payload), done::countDown);
    assertTrue(done.await(10, TimeUnit.SECONDS));
  }

  /** Crash point 12: the commit worked, but the worker only sees an error. */
  @Test
  void resultIsWrittenAgainAfterALostReply() throws Exception {
    FakeStore store =
        new FakeStore() {
          @Override
          synchronized boolean succeed(Job job, OffsetDateTime at, List<Effect> effects)
              throws SQLException {
            super.succeed(job, at, effects);
            if (writes.size() == 1) {
              throw new SQLException("connection reset", "08006");
            }
            return false; // the second write matches no row
          }
        };
    runOne(store, "{\"work_ms\": 0}");
    assertEquals(List.of("succeed", "succeed"), store.writes);
  }

  @Test
  void effectsThatPostgresRejectsFailTheJob() throws Exception {
    FakeStore store =
        new FakeStore() {
          @Override
          synchronized boolean succeed(Job job, OffsetDateTime at, List<Effect> effects)
              throws SQLException {
            throw new SQLException("duplicate key", "23505");
          }
        };
    runOne(store, "{\"work_ms\": 0}");
    assertEquals(List.of("fail SQLException true"), store.writes);
  }

  @Test
  void badPayloadIsAPermanentFailure() throws Exception {
    FakeStore store = new FakeStore();
    runOne(store, "{\"work_ms\": -1}");
    assertEquals(List.of("fail InvalidPayload false"), store.writes);
  }

  @Test
  void messagesStayUncommittedUntilTheClaimWorks() throws Exception {
    TopicPartition partition = new TopicPartition(TOPIC, 0);
    MockConsumer<byte[], byte[]> consumer = new MockConsumer<>("earliest");
    CountDownLatch stop = new CountDownLatch(1);
    CountDownLatch claimedTwice = new CountDownLatch(2);
    List<Boolean> committedAtClaim = new ArrayList<>();
    JobStore store =
        new FakeStore() {
          @Override
          List<Job> claim(List<UUID> ids) throws SQLException {
            committedAtClaim.add(
                consumer.committed(java.util.Set.of(partition)).get(partition) != null);
            claimedTwice.countDown();
            if (claimedTwice.getCount() > 0) {
              throw new SQLException("restarting", "57P01");
            }
            return List.of();
          }
        };
    byte[] message =
        java.nio.file.Files.readAllBytes(
            java.nio.file.Path.of("../../contracts/samples/valid/java-retry.json"));
    consumer.schedulePollTask(
        () -> {
          consumer.rebalance(List.of(partition));
          consumer.updateBeginningOffsets(Map.of(partition, 0L));
          consumer.addRecord(new ConsumerRecord<>(TOPIC, 0, 0, null, message));
        });
    Lane lane = new Lane(worker(store), TOPIC, 2, consumer);
    Thread thread =
        Thread.ofPlatform()
            .start(
                () -> {
                  try {
                    lane.run(stop);
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                });
    assertTrue(claimedTwice.await(10, TimeUnit.SECONDS));
    long deadline = System.nanoTime() + 5_000_000_000L;
    while (consumer.committed(java.util.Set.of(partition)).get(partition) == null) {
      assertTrue(System.nanoTime() < deadline, "offset was never committed");
      Thread.sleep(20);
    }
    assertEquals(1, consumer.committed(java.util.Set.of(partition)).get(partition).offset());
    assertEquals(List.of(false, false), committedAtClaim);
    stop.countDown();
    thread.join(10_000);
    assertTrue(consumer.closed());
  }

  @Test
  void stoppingAfterTheHandlerDoesNotInterruptTheWrite() {
    Attempt attempt = new Attempt(null);
    attempt.begin();
    assertNull(attempt.end());
    attempt.stop("lost");
    assertFalse(Thread.interrupted());
  }

  @Test
  void stoppingBeforeTheHandlerInterruptsItWhenItStarts() {
    Attempt attempt = new Attempt(null);
    attempt.stop("cancelled");
    attempt.begin();
    assertTrue(Thread.currentThread().isInterrupted());
    assertEquals("cancelled", attempt.end());
    assertFalse(Thread.interrupted()); // end() cleared it
  }

  @Test
  void onlyOutagesAreTransient() {
    for (String state : List.of("08006", "40P01", "53300", "57P01")) {
      assertTrue(Database.isTransient(new SQLException("x", state)), state);
    }
    for (String state : List.of("23505", "22021", "42601")) {
      assertFalse(Database.isTransient(new SQLException("x", state)), state);
    }
  }

  @Test
  void sqlParametersCanRepeat() {
    Sql sql = Sql.parse("SELECT $2, $1, $2::text");
    assertEquals(new Sql("SELECT ?, ?, ?::text", List.of(2, 1, 2)), sql);
  }
}
