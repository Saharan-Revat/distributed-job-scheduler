package djs.worker;

import java.security.SecureRandom;
import java.util.UUID;

final class Ids {
  private static final SecureRandom RANDOM = new SecureRandom();

  private Ids() {}

  /** A time-ordered UUID (RFC 9562, version 7). */
  static UUID uuid7() {
    long high = System.currentTimeMillis() << 16 | 0x7000 | RANDOM.nextInt(0x1000);
    long low = RANDOM.nextLong() >>> 2 | 1L << 63;
    return new UUID(high, low);
  }

  /** New for every process start, so a restart never looks like its dead predecessor. */
  static String workerId() {
    String host = System.getenv("HOSTNAME"); // set in every container
    if (host == null || host.isBlank()) {
      host = "local";
    }
    String random = uuid7().toString();
    return "java-%s-%d-%s"
        .formatted(host, ProcessHandle.current().pid(), random.substring(random.length() - 8));
  }
}
