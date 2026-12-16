package djs.worker;

import java.io.IOException;
import java.io.InputStream;
import java.nio.charset.StandardCharsets;
import java.sql.Connection;
import java.sql.PreparedStatement;
import java.sql.SQLException;
import java.util.ArrayList;
import java.util.List;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

/**
 * A statement from resources/sql. Those files are exported from the Python worker by
 * scripts/export_worker_sql.py, so both workers run exactly the same claim and finish rules.
 *
 * <p>They use $1, $2 and so on. JDBC only knows "?", so the numbers are kept here to bind each
 * value everywhere it is used.
 */
record Sql(String text, List<Integer> order) {
  private static final Pattern PARAMETER = Pattern.compile("\\$(\\d+)");

  static Sql load(String name) {
    try (InputStream in = Sql.class.getResourceAsStream("/sql/" + name + ".sql")) {
      return parse(new String(in.readAllBytes(), StandardCharsets.UTF_8));
    } catch (IOException e) {
      throw new IllegalStateException("cannot read " + name, e);
    }
  }

  static Sql parse(String numbered) {
    List<Integer> order = new ArrayList<>();
    Matcher m = PARAMETER.matcher(numbered);
    String text =
        m.replaceAll(
            match -> {
              order.add(Integer.parseInt(match.group(1)));
              return "?";
            });
    return new Sql(text, List.copyOf(order));
  }

  PreparedStatement prepare(Connection connection, Object... values) throws SQLException {
    PreparedStatement statement = connection.prepareStatement(text);
    for (int i = 0; i < order.size(); i++) {
      statement.setObject(i + 1, values[order.get(i) - 1]);
    }
    return statement;
  }
}
