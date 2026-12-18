package djs.worker;

import java.time.Duration;
import java.util.Map;

/** Read from the same DJS_* environment variables, with the same defaults, as the Python worker. */
record Settings(
    String databaseUrl,
    String kafkaBootstrap,
    String redisUrl,
    String serviceVersion,
    int dbPoolSize,
    int kafkaDeliveryTimeoutMs,
    int slotsHigh,
    int slotsNormal,
    int slotsLow,
    int slotsRetry,
    double leaseSeconds,
    double heartbeatSeconds,
    double heartbeatTtlSeconds,
    double retryBaseSeconds,
    double retryCapSeconds,
    int shutdownGraceSeconds,
    int healthPort) {

  static Settings from(Map<String, String> env) {
    return new Settings(
        env.getOrDefault("DJS_DATABASE_URL", "postgresql://djs:djs@localhost:5432/djs"),
        env.getOrDefault("DJS_KAFKA_BOOTSTRAP", "localhost:9092"),
        env.getOrDefault("DJS_REDIS_URL", "redis://localhost:6379/0"),
        env.getOrDefault("DJS_SERVICE_VERSION", "dev"),
        integer(env, "DJS_DB_POOL_SIZE", 10),
        integer(env, "DJS_KAFKA_DELIVERY_TIMEOUT_MS", 10_000),
        integer(env, "DJS_SLOTS_HIGH", 16),
        integer(env, "DJS_SLOTS_NORMAL", 10),
        integer(env, "DJS_SLOTS_LOW", 4),
        integer(env, "DJS_SLOTS_RETRY", 4),
        number(env, "DJS_LEASE_SECONDS", 30),
        number(env, "DJS_HEARTBEAT_SECONDS", 1),
        number(env, "DJS_HEARTBEAT_TTL_SECONDS", 5),
        number(env, "DJS_RETRY_BASE_SECONDS", 1),
        number(env, "DJS_RETRY_CAP_SECONDS", 300),
        integer(env, "DJS_SHUTDOWN_GRACE_SECONDS", 25),
        integer(env, "DJS_HEALTH_PORT", 0));
  }

  Duration heartbeat() {
    return seconds(heartbeatSeconds);
  }

  Duration heartbeatTtl() {
    return seconds(heartbeatTtlSeconds);
  }

  Duration lease() {
    return seconds(leaseSeconds);
  }

  private static Duration seconds(double s) {
    return Duration.ofNanos((long) (s * 1e9));
  }

  private static int integer(Map<String, String> env, String name, int fallback) {
    return env.containsKey(name) ? Integer.parseInt(env.get(name)) : fallback;
  }

  private static double number(Map<String, String> env, String name, double fallback) {
    return env.containsKey(name) ? Double.parseDouble(env.get(name)) : fallback;
  }
}
