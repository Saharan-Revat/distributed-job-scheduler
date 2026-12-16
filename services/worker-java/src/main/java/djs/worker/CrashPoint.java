package djs.worker;

import java.io.IOException;

/**
 * Named crash points, used only by tests and fault injection.
 *
 * <p>Set DJS_CRASH_POINT=&lt;name&gt; and the process kills itself there with SIGKILL, which skips
 * all cleanup, just like a real crash.
 */
final class CrashPoint {
  private static final String POINT = System.getenv("DJS_CRASH_POINT");

  private CrashPoint() {}

  static void at(String name) {
    if (!name.equals(POINT)) {
      return;
    }
    try {
      // Java cannot send itself SIGKILL. Runtime.halt would be a normal exit.
      new ProcessBuilder("sh", "-c", "kill -9 " + ProcessHandle.current().pid()).start();
      while (true) {
        Thread.sleep(1000); // never continue past the crash point
      }
    } catch (IOException | InterruptedException e) {
      Runtime.getRuntime().halt(1);
    }
  }
}
