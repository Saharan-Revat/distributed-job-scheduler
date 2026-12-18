package djs.worker;

import com.zaxxer.hikari.HikariDataSource;
import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import org.slf4j.bridge.SLF4JBridgeHandler;

final class Main {
  private Main() {}

  public static void main(String[] args) throws InterruptedException, java.io.IOException {
    SLF4JBridgeHandler.removeHandlersForRootLogger();
    SLF4JBridgeHandler.install();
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
                  // A stop that finished cleanly is a success. Otherwise the JVM reports 143,
                  // and Kubernetes shows every normal rollout as a failed container.
                  if (!main.isAlive()) {
                    Runtime.getRuntime().halt(0);
                  }
                }));

    String workerId = Ids.workerId();
    // Closed last, so that it can send what the others recorded.
    try (Telemetry telemetry = Telemetry.start(s, workerId);
        Health health = new Health().serve(s.healthPort());
        HikariDataSource pool = Database.createPool(s.databaseUrl(), s.dbPoolSize());
        RedisHeartbeat heartbeat = new RedisHeartbeat(s, workerId);
        DeadLetters deadLetters = new DeadLetters(Kafka.producer(s))) {
      new Worker(new JobStore(pool, workerId, s), deadLetters, heartbeat, telemetry, s)
          .run(stop, health);
    }
  }
}
