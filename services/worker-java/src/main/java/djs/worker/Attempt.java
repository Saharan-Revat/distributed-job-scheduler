package djs.worker;

/**
 * One run of a job on this worker, and the only safe way to interrupt it.
 *
 * <p>Only the handler may be interrupted. An interrupt while the result is being written would
 * close the database connection in the middle of a commit.
 */
final class Attempt {
  private enum Phase {
    WAITING,
    HANDLING,
    DONE
  }

  final Job job;
  private Phase phase = Phase.WAITING;
  private Thread thread;
  private String stoppedFor;

  Attempt(Job job) {
    this.job = job;
  }

  /** Called on the job's own thread just before its handler. */
  synchronized void begin() {
    phase = Phase.HANDLING;
    thread = Thread.currentThread();
    if (stoppedFor != null) {
      thread.interrupt();
    }
  }

  /** Called from any thread. Does nothing once the handler has returned. */
  synchronized void stop(String reason) {
    if (phase == Phase.DONE || stoppedFor != null) {
      return;
    }
    stoppedFor = reason;
    if (phase == Phase.HANDLING) {
      thread.interrupt();
    }
  }

  /** Called when the handler returned or threw. Returns why it was stopped, or null. */
  synchronized String end() {
    phase = Phase.DONE;
    Thread.interrupted(); // a late interrupt must not reach the database calls that follow
    return stoppedFor;
  }
}
