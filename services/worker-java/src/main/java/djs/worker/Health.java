package djs.worker;

import com.sun.net.httpserver.HttpServer;
import java.io.IOException;
import java.net.InetSocketAddress;
import java.util.Map;
import java.util.concurrent.ConcurrentHashMap;

/**
 * Health endpoints for Kubernetes probes, on DJS_HEALTH_PORT (0 means off). The same rules as
 * djs_common/health.py: /healthz never checks Postgres, Kafka or Redis, because restarting a worker
 * cannot fix them.
 */
final class Health implements AutoCloseable {
  private static final long STALE_NANOS = 30_000_000_000L;

  private final Map<String, Long> beats = new ConcurrentHashMap<>();
  private volatile boolean ready;
  private HttpServer server;

  void beat(String loop) {
    beats.put(loop, System.nanoTime());
  }

  void ready(boolean ready) {
    this.ready = ready;
  }

  boolean live() {
    long now = System.nanoTime();
    return beats.values().stream().allMatch(at -> now - at < STALE_NANOS);
  }

  Health serve(int port) throws IOException {
    if (port == 0) {
      return this;
    }
    server = HttpServer.create(new InetSocketAddress(port), 0);
    server.createContext("/healthz", e -> answer(e, live()));
    server.createContext("/readyz", e -> answer(e, ready && live()));
    server.setExecutor(null); // the server's own single thread is enough
    server.start();
    return this;
  }

  private static void answer(com.sun.net.httpserver.HttpExchange exchange, boolean ok)
      throws IOException {
    exchange.sendResponseHeaders(ok ? 200 : 503, -1);
    exchange.close();
  }

  @Override
  public void close() {
    if (server != null) {
      server.stop(0);
    }
  }
}
