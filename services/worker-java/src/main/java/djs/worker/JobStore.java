package djs.worker;

import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.ResultSet;
import java.sql.SQLException;
import java.time.OffsetDateTime;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import javax.sql.DataSource;

/** The claim and finish rules from PLAN.md section 3.1. */
class JobStore {
  private static final Sql CLAIM = Sql.load("claim");
  private static final Sql SUCCEED = Sql.load("succeed");
  private static final Sql FAIL = Sql.load("fail");
  private static final Sql CANCELLED = Sql.load("cancelled");
  private static final Sql RENEW = Sql.load("renew");
  private static final Sql CHECK = Sql.load("check");

  final String workerId;
  private final DataSource pool;
  private final Settings s;

  JobStore(DataSource pool, String workerId, Settings s) {
    this.pool = pool;
    this.workerId = workerId;
    this.s = s;
  }

  /** Claim the jobs still waiting. Missing ones are duplicates or were cancelled. */
  List<Job> claim(List<UUID> ids) throws SQLException {
    try (Connection c = pool.getConnection();
        PreparedStatement p =
            CLAIM.prepare(c, uuids(c, ids), workerId, s.leaseSeconds(), s.serviceVersion());
        ResultSet r = p.executeQuery()) {
      List<Job> jobs = new ArrayList<>();
      while (r.next()) {
        jobs.add(
            new Job(
                r.getObject("id", UUID.class),
                r.getInt("attempt"),
                r.getString("job_type"),
                r.getString("payload")));
      }
      return jobs;
    }
  }

  /** False means this attempt no longer owns the job and nothing was written. */
  boolean succeed(Job job, OffsetDateTime startedAt, List<Effect> effects) throws SQLException {
    try (Connection c = pool.getConnection();
        PreparedStatement p =
            SUCCEED.prepare(
                c,
                job.id(),
                job.attempt(),
                workerId,
                startedAt,
                c.createArrayOf("text", effects.stream().map(Effect::name).toArray()),
                c.createArrayOf("bigint", effects.stream().map(Effect::amount).toArray()));
        ResultSet r = p.executeQuery()) {
      return r.next();
    }
  }

  /** Return the job's new status, or null if this attempt no longer owns it. */
  String fail(Job job, OffsetDateTime startedAt, Throwable error, boolean retryable)
      throws SQLException {
    String message = String.valueOf(error.getMessage()).replace("\0", "");
    message = message.substring(0, Math.min(2000, message.length()));
    // Replaces half of a surrogate pair, which Postgres would reject.
    message = new String(message.getBytes(StandardCharsets.UTF_8), StandardCharsets.UTF_8);
    try (Connection c = pool.getConnection();
        PreparedStatement p =
            FAIL.prepare(
                c,
                job.id(),
                job.attempt(),
                workerId,
                startedAt,
                error.getClass().getSimpleName(),
                message,
                retryable,
                s.retryBaseSeconds(),
                s.retryCapSeconds());
        ResultSet r = p.executeQuery()) {
      return r.next() ? r.getString("status") : null;
    }
  }

  boolean cancelled(Job job, OffsetDateTime startedAt) throws SQLException {
    try (Connection c = pool.getConnection();
        PreparedStatement p = CANCELLED.prepare(c, job.id(), job.attempt(), workerId, startedAt);
        ResultSet r = p.executeQuery()) {
      return r.next();
    }
  }

  /** Attempts this worker still owns, mapped to whether a cancel was requested. */
  Map<Job.Key, Boolean> owned(Collection<UUID> ids, boolean renew) throws SQLException {
    try (Connection c = pool.getConnection();
        PreparedStatement p =
            renew
                ? RENEW.prepare(c, uuids(c, ids), workerId, s.leaseSeconds())
                : CHECK.prepare(c, uuids(c, ids), workerId);
        ResultSet r = p.executeQuery()) {
      Map<Job.Key, Boolean> owned = new HashMap<>();
      while (r.next()) {
        owned.put(
            new Job.Key(r.getObject("id", UUID.class), r.getInt("attempt")),
            r.getBoolean("cancel_requested"));
      }
      return owned;
    }
  }

  private static java.sql.Array uuids(Connection c, Collection<UUID> ids) throws SQLException {
    return c.createArrayOf("uuid", ids.toArray());
  }
}
