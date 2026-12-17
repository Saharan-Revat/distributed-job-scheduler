package djs.worker;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.pattern.ThrowableProxyConverter;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.LayoutBase;
import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.node.ObjectNode;
import io.opentelemetry.api.trace.Span;
import io.opentelemetry.api.trace.SpanContext;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;

/** JSON lines with the same keys as the Python services. Key-value pairs become top-level keys. */
public final class JsonLayout extends LayoutBase<ILoggingEvent> {
  private static final DateTimeFormatter TIME =
      DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSxxx").withZone(ZoneOffset.UTC);

  private final String version = System.getenv().getOrDefault("DJS_SERVICE_VERSION", "dev");
  private final ThrowableProxyConverter throwables = new ThrowableProxyConverter();

  @Override
  public void start() {
    throwables.start();
    super.start();
  }

  @Override
  public String doLayout(ILoggingEvent event) {
    ObjectNode line = Json.MAPPER.createObjectNode();
    line.put("ts", TIME.format(event.getInstant()));
    line.put("level", event.getLevel() == Level.WARN ? "WARNING" : event.getLevel().toString());
    line.put("service", "worker-java");
    line.put("version", version);
    line.put("logger", event.getLoggerName());
    line.put("msg", event.getFormattedMessage());
    if (event.getKeyValuePairs() != null) {
      for (var pair : event.getKeyValuePairs()) {
        switch (pair.value) {
          case Integer n -> line.put(pair.key, n);
          case Long n -> line.put(pair.key, n);
          case null -> line.putNull(pair.key);
          default -> line.put(pair.key, pair.value.toString());
        }
      }
    }
    SpanContext span = Span.current().getSpanContext(); // layouts run on the logging thread
    if (span.isValid()) {
      line.put("trace_id", span.getTraceId());
      line.put("span_id", span.getSpanId());
    }
    if (event.getThrowableProxy() != null) {
      line.put("exception", throwables.convert(event));
    }
    try {
      return Json.MAPPER.writeValueAsString(line) + "\n";
    } catch (JsonProcessingException e) {
      return "{\"level\":\"ERROR\",\"service\":\"worker-java\",\"msg\":\"unprintable log line\"}\n";
    }
  }
}
