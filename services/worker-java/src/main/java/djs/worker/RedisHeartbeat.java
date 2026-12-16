package djs.worker;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import redis.clients.jedis.DefaultJedisClientConfig;
import redis.clients.jedis.HostAndPort;
import redis.clients.jedis.RedisClient;
import redis.clients.jedis.exceptions.JedisException;
import redis.clients.jedis.params.SetParams;
import redis.clients.jedis.util.JedisURIHelper;

final class RedisHeartbeat implements Heartbeat, AutoCloseable {
  private static final Logger log = LoggerFactory.getLogger(RedisHeartbeat.class);

  private final RedisClient redis;
  private final String key;
  private final long ttlMs;
  private boolean healthy = true;

  RedisHeartbeat(Settings s, String workerId) {
    java.net.URI uri = java.net.URI.create(s.redisUrl());
    redis =
        RedisClient.builder()
            .hostAndPort(new HostAndPort(uri.getHost(), uri.getPort() < 0 ? 6379 : uri.getPort()))
            .clientConfig(
                DefaultJedisClientConfig.builder()
                    .timeoutMillis(250) // give up quickly: the next beat is a second away
                    .user(JedisURIHelper.getUser(uri))
                    .password(JedisURIHelper.getPassword(uri))
                    .database(JedisURIHelper.getDBIndex(uri))
                    .build())
            .build();
    key = "djs:hb:" + workerId;
    ttlMs = s.heartbeatTtl().toMillis();
  }

  @Override
  public synchronized void beat() {
    try {
      redis.set(key, "1", SetParams.setParams().px(ttlMs));
      if (!healthy) {
        log.info("heartbeat restored");
      }
      healthy = true;
    } catch (JedisException e) {
      if (healthy) {
        log.atWarn().addKeyValue("error", e).log("heartbeat failed");
      }
      healthy = false;
    }
  }

  @Override
  public void remove() {
    try {
      redis.del(key);
    } catch (JedisException e) {
      log.atInfo().addKeyValue("error", e).log("heartbeat not removed; it will expire");
    }
  }

  @Override
  public void close() {
    redis.close();
  }
}
