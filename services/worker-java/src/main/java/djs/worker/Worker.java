package djs.worker;

import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.StatusCode;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.Scope;
import java.sql.SQLException;
import java.time.Duration;
import java.time.OffsetDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.slf4j.spi.LoggingEventBuilder;

/** Runs the lanes, the jobs they claim, and the loops that keep those jobs owned. */
final class Worker {
  private static final Logger log = LoggerFactory.getLogger(Worker.class);

  @FunctionalInterface
  interface Write<T> {
    T run() throws SQLException;
  }

  @FunctionalInterface
  interface Body {
    void run() throws Exception;
  }

  final JobStore store;
  final DeadLetters deadLetters;
  final Telemetry telemetry;
  private final Heartbeat heartbeat;
  private final Settings s;
  private final Map<Job.Key, Attempt> active = new ConcurrentHashMap<>();

  Worker(
      JobStore store,
      DeadLetters deadLetters,
      Heartbeat heartbeat,
      Telemetry telemetry,
      Settings s) {
    this.telemetry = telemetry;
    this.store = store;
    this.deadLetters = deadLetters;
    this.heartbeat = heartbeat;
    this.s = s;
  }

  void run(CountDownLatch stop) throws InterruptedException {
    run(stop, new Health());
  }

  void run(CountDownLatch stop, Health health) throws InterruptedException {
    List<Lane> lanes = new ArrayList<>();
    Map<String, Integer> sizes =
        Map.of(
            "high", s.slotsHigh(),
            "normal", s.slotsNormal(),
            "low", s.slotsLow(),
            "retry", s.slotsRetry());
    sizes.forEach(
        (name, size) ->
            lanes.add(new Lane(this, "jobs.java." + name, size, Kafka.consumer(s, name, size))));

    AttributeKey<String> laneKey = AttributeKey.stringKey("lane");
    telemetry.gauge(
        "djs.worker.busy",
        "Jobs running",
        m -> lanes.forEach(l -> m.record(l.busy(), Attributes.of(laneKey, l.name()))));
    telemetry.gauge(
        "djs.worker.slots",
        "Job limit",
        m -> lanes.forEach(l -> m.record(l.size(), Attributes.of(laneKey, l.name()))));

    CountDownLatch finished = new CountDownLatch(1);
    heartbeat.beat(); // be visibly alive before claiming anything
    health.beat("heartbeat");
    Thread beats =
        startThread(
            "heartbeat",
            () -> {
              while (!finished.await(s.heartbeat().toNanos(), TimeUnit.NANOSECONDS)) {
                heartbeat.beat();
                health.beat("heartbeat");
              }
            });
    Thread ownership = startThread("ownership", () -> keepOwnership(finished));
    log.atInfo().addKeyValue("worker_id", store.workerId).log("worker started");

    List<Thread> threads = new ArrayList<>();
    for (Lane lane : lanes) {
      threads.add(startThread("lane", () -> lane.run(stop)));
    }
    health.ready(true);
    stop.await();
    health.ready(false);
    long deadline = System.nanoTime() + Duration.ofSeconds(s.shutdownGraceSeconds()).toNanos();
    for (Thread t : threads) {
      t.join();
    }
    if (!waitForJobs(deadline)) {
      log.atWarn().addKeyValue("count", active.size()).log("stopped with jobs still running");
      active.values().forEach(a -> a.stop("shutdown"));
      waitForJobs(System.nanoTime() + Duration.ofSeconds(2).toNanos());
    }
    // Leases stay alive until the last job is done or given up.
    finished.countDown();
    beats.join();
    ownership.join(Duration.ofSeconds(1));
    heartbeat.remove();
    log.atInfo().addKeyValue("worker_id", store.workerId).log("worker stopped");
  }

  private boolean waitForJobs(long deadline) throws InterruptedException {
    while (!active.isEmpty()) {
      if (System.nanoTime() > deadline) {
        return false;
      }
      Thread.sleep(20);
    }
    return true;
  }

  /**
   * A worker that lost one of its loops must not stay half alive. Ending the process hands its jobs
   * to other workers, exactly like a crash.
   */
  private static Thread startThread(String name, Body body) {
    return Thread.ofPlatform()
        .name(name)
        .start(
            () -> {
              try {
                body.run();
              } catch (Throwable t) {
                log.atError().setCause(t).addKeyValue("thread", name).log("worker failed");
                Runtime.getRuntime().halt(1);
              }
            });
  }

  /** Renew leases, and stop handlers whose job was cancelled or taken over. */
  private void keepOwnership(CountDownLatch finished) throws Exception {
    long renewed = 0;
    boolean everRenewed = false;
    while (!finished.await(s.heartbeat().toNanos(), TimeUnit.NANOSECONDS)) {
      Map<Job.Key, Attempt> mine = Map.copyOf(active);
      if (mine.isEmpty()) {
        continue;
      }
      // A new job starts with a full lease, so renewing all on one clock is enough.
      boolean renew = !everRenewed || System.nanoTime() - renewed >= s.lease().toNanos() / 3;
      Map<Job.Key, Boolean> owned;
      try {
        List<UUID> ids = mine.keySet().stream().map(Job.Key::id).toList();
        owned = store.owned(ids, renew);
      } catch (SQLException e) {
        if (!Database.isTransient(e)) {
          throw e;
        }
        log.atWarn().addKeyValue("error", e).log("lease check failed; will retry");
        continue;
      }
      if (renew) {
        renewed = System.nanoTime();
        everRenewed = true;
      }
      mine.forEach(
          (key, attempt) -> {
            Boolean cancel = owned.get(key);
            if (cancel == null) {
              attempt.stop("lost");
            } else if (cancel) {
              attempt.stop("cancelled");
            }
          });
    }
  }

  /** Run a claimed job on its own virtual thread. The context holds its claim span. */
  void start(Job job, Context context, Runnable whenDone) {
    Attempt attempt = new Attempt(job);
    active.put(job.key(), attempt);
    Thread.ofVirtual()
        .name("job-" + job.id())
        .start(
            () -> {
              try {
                traceJob(attempt, context);
              } catch (Throwable t) {
                // The lease is no longer renewed, so the reaper recovers the job.
                fields(log.atError().setCause(t), job).log("job result could not be recorded");
              } finally {
                active.remove(job.key());
                whenDone.run();
              }
            });
  }

  private void traceJob(Attempt attempt, Context context)
      throws SQLException, InterruptedException {
    long begun = System.nanoTime();
    Job job = attempt.job;
    String outcome = "unrecorded";
    Span span =
        telemetry
            .tracer
            .spanBuilder("job.run")
            .setParent(context)
            .setAllAttributes(Telemetry.attributes(job, store.workerId))
            .startSpan();
    try (Scope scope = span.makeCurrent()) {
      outcome = runJob(attempt, span);
    } finally {
      span.setAttribute(Telemetry.OUTCOME, outcome);
      if (List.of("lost", "discarded", "unrecorded").contains(outcome)) {
        span.setStatus(StatusCode.ERROR, outcome);
      }
      span.end();
      telemetry.runTime.record(
          (System.nanoTime() - begun) / 1e9,
          Attributes.of(
              AttributeKey.stringKey("job_type"),
              job.type(),
              AttributeKey.stringKey("outcome"),
              outcome));
    }
  }

  /**
   * Returns the outcome: succeeded, failed, dead, cancelled, lost, discarded (another attempt owns
   * the job) or unrecorded (the database could not be reached, or the worker is stopping).
   */
  private String runJob(Attempt attempt, Span span) throws SQLException, InterruptedException {
    CrashPoint.at("worker.in_handler");
    Job job = attempt.job;
    OffsetDateTime started = OffsetDateTime.now(ZoneOffset.UTC);
    List<Effect> effects = null;
    Throwable error = null;
    attempt.begin();
    try {
      effects = Handlers.run(job);
    } catch (Throwable t) {
      error = t;
    }
    String stoppedFor = attempt.end();

    if (effects != null) {
      CrashPoint.at("worker.after_handler");
      List<Effect> done = effects;
      try {
        Boolean owned = record(job, () -> store.succeed(job, started, done));
        CrashPoint.at("worker.after_finish");
        if (Boolean.TRUE.equals(owned)) {
          fields(log.atInfo(), job).log("job succeeded");
        }
        return outcome(owned, "succeeded", job);
      } catch (SQLException e) {
        error = e; // Postgres rejected the effects
      }
    } else if (stoppedFor != null) {
      Boolean owned = true;
      if (stoppedFor.equals("cancelled")) {
        owned = record(job, () -> store.cancelled(job, started));
      }
      fields(log.atInfo(), job).addKeyValue("reason", stoppedFor).log("job stopped");
      return outcome(owned, stoppedFor.equals("shutdown") ? "unrecorded" : stoppedFor, job);
    }

    CrashPoint.at("worker.before_fail");
    Throwable cause = error;
    boolean retryable = Handlers.isRetryable(cause);
    span.recordException(cause);
    span.setStatus(StatusCode.ERROR, cause.toString());
    // An empty status means that another attempt owns the job.
    String status =
        record(
            job,
            () -> {
              String s = store.fail(job, started, cause, retryable);
              return s == null ? "" : s;
            });
    fields(log.atWarn(), job)
        .addKeyValue("error", cause)
        .addKeyValue("new_status", "".equals(status) ? null : status)
        .log("job failed");
    Boolean owned = status == null ? null : (Boolean) !status.isEmpty();
    return outcome(
        owned,
        switch (status) {
          case "DEAD" -> "dead";
          case "CANCELLED" -> "cancelled";
          case null, default -> "failed";
        },
        job);
  }

  /**
   * Retry while the lease could still be ours. After that, lease recovery owns the job and this
   * returns null.
   *
   * <p>If the connection drops during a commit, we cannot know whether it worked. Writing again is
   * safe: the second write matches no row.
   */
  private <T> T record(Job job, Write<T> write) throws SQLException, InterruptedException {
    long deadline = System.nanoTime() + s.lease().toNanos();
    Span span = telemetry.tracer.spanBuilder("job.record").startSpan();
    try {
      while (true) {
        try {
          return write.run();
        } catch (SQLException e) {
          span.recordException(e);
          if (!Database.isTransient(e)) {
            span.setStatus(StatusCode.ERROR, "rejected");
            throw e;
          }
          if (System.nanoTime() > deadline) {
            fields(log.atError(), job).addKeyValue("error", e).log("result not recorded");
            span.setStatus(StatusCode.ERROR, "not recorded");
            return null;
          }
          Thread.sleep(500);
        }
      }
    } finally {
      span.end();
    }
  }

  /** The outcome, unless this attempt had lost the job or the result could not be written. */
  private static String outcome(Boolean owned, String outcome, Job job) {
    if (owned == null) {
      return "unrecorded";
    }
    if (!owned) {
      fields(log.atWarn(), job).log("result discarded; attempt no longer owns the job");
      return "discarded";
    }
    return outcome;
  }

  static LoggingEventBuilder fields(LoggingEventBuilder event, Job job) {
    return event
        .addKeyValue("job_id", job.id())
        .addKeyValue("attempt", job.attempt())
        .addKeyValue("job_type", job.type());
  }
}
