package djs.worker;

import com.zaxxer.hikari.HikariConfig;
import com.zaxxer.hikari.HikariDataSource;
import java.net.URI;
import java.net.URLDecoder;
import java.nio.charset.StandardCharsets;
import java.sql.SQLException;
import java.sql.SQLRecoverableException;
import java.sql.SQLTransientException;

final class Database {
  private Database() {}

  static HikariDataSource createPool(String url, int size) {
    URI uri = URI.create(url);
    String[] user = uri.getRawUserInfo().split(":", 2);
    HikariConfig config = new HikariConfig();
    config.setJdbcUrl(
        "jdbc:postgresql://%s:%d%s"
            .formatted(uri.getHost(), uri.getPort() < 0 ? 5432 : uri.getPort(), uri.getRawPath()));
    config.setUsername(decode(user[0]));
    config.setPassword(user.length > 1 ? decode(user[1]) : "");
    config.setMaximumPoolSize(size);
    config.setMinimumIdle(Math.min(2, size));
    config.setConnectionTimeout(5_000);
    config.setInitializationFailTimeout(-1); // start even if Postgres is not up yet
    config.addDataSourceProperty("ApplicationName", "worker-java");
    config.addDataSourceProperty("connectTimeout", "5");
    config.addDataSourceProperty("socketTimeout", "30"); // a dead connection must not hang forever
    config.addDataSourceProperty("tcpKeepAlive", "true");
    return new HikariDataSource(config);
  }

  private static String decode(String s) {
    return URLDecoder.decode(s.replace("+", "%2B"), StandardCharsets.UTF_8);
  }

  /** True if the database is unreachable, restarting or overloaded, so trying again makes sense. */
  static boolean isTransient(SQLException e) {
    if (e instanceof SQLTransientException || e instanceof SQLRecoverableException) {
      return true;
    }
    String state = e.getSQLState();
    return state != null
        && (state.startsWith("08") // connection lost
            || state.startsWith("40") // deadlock or serialization
            || state.startsWith("53") // out of connections, memory or disk
            || state.startsWith("57")); // shutting down or cancelled
  }
}
