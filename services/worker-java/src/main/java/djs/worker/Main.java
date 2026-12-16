package djs.worker;

import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;

final class Main {
  private Main() {}

  public static void main(String[] args) throws InterruptedException {
    Settings s = Settings.from(System.getenv());
    CountDownLatch stop = new CountDownLatch(1);
    Thread main = Thread.currentThread();
    // The JVM exits when its shutdown hooks return, so this one waits for the clean stop.
    Runtime.getRuntime()
        .addShutdownHook(
            new Thread(
                () -> {
                  stop.countDown();
                  try {
                    main.join(Duration.ofSeconds(s.shutdownGraceSeconds() + 10));
                  } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                  }
                }));

    String workerId = Ids.workerId();
    try (HikariDataSource pool = Database.createPool(s.databaseUrl(), s.dbPoolSize());
        RedisHeartbeat heartbeat = new RedisHeartbeat(s, workerId);
        DeadLetters deadLetters = new DeadLetters(Kafka.producer(s))) {
      new Worker(new JobStore(pool, workerId, s), deadLetters, heartbeat, s).run(stop);
    }
  }
}
