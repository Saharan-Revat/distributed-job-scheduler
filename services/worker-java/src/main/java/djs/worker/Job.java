package djs.worker;

import java.util.UUID;

/** A claimed job. The payload is the raw JSON text from Postgres. */
record Job(UUID id, int attempt, String type, String payload) {
  /** One run of a job. The attempt number is also the fencing token. */
  record Key(UUID id, int attempt) {}

  Key key() {
    return new Key(id, attempt);
  }
}
