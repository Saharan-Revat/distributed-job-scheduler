package djs.worker;

import io.opentelemetry.api.OpenTelemetry;
import io.opentelemetry.api.common.AttributeKey;
import io.opentelemetry.api.common.Attributes;
import io.opentelemetry.api.metrics.DoubleHistogram;
import io.opentelemetry.api.metrics.Meter;
import io.opentelemetry.api.metrics.ObservableLongMeasurement;
import io.opentelemetry.api.trace.Tracer;
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator;
import io.opentelemetry.context.Context;
import io.opentelemetry.context.propagation.TextMapGetter;
import io.opentelemetry.sdk.autoconfigure.AutoConfiguredOpenTelemetrySdk;
import java.nio.charset.StandardCharsets;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import org.apache.kafka.common.header.Header;
import org.apache.kafka.common.header.Headers;

/**
 * Traces and metrics with the same names as the Python worker, sent over OTLP to
 * OTEL_EXPORTER_OTLP_ENDPOINT. Without that variable nothing is recorded or sent.
 */
final class Telemetry implements AutoCloseable {
  static final AttributeKey<String> JOB_ID = AttributeKey.stringKey("djs.job.id");
  static final AttributeKey<String> JOB_TYPE = AttributeKey.stringKey("djs.job.type");
  static final AttributeKey<Long> ATTEMPT = AttributeKey.longKey("djs.attempt");
  static final AttributeKey<String> WORKER_ID = AttributeKey.stringKey("djs.worker.id");
  static final AttributeKey<String> OUTCOME = AttributeKey.stringKey("djs.outcome");

  // The same limits, in seconds, as djs_common/telemetry.py.
  private static final List<Double> SECONDS =
      List.of(
          0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
          300.0);

  private static final TextMapGetter<Headers> HEADERS =
      new TextMapGetter<>() {
        @Override
        public String get(Headers headers, String key) {
          Header header = headers == null ? null : headers.lastHeader(key);
          return header == null || header.value() == null
              ? null
              : new String(header.value(), StandardCharsets.UTF_8);
        }
      };

  final Tracer tracer;
  final DoubleHistogram queueTime;
  final DoubleHistogram runTime;
  private final Meter meter;
  private final AutoCloseable sdk;

  private Telemetry(OpenTelemetry otel, AutoCloseable sdk) {
    this.sdk = sdk;
    tracer = otel.getTracer("djs");
    meter = otel.getMeter("djs");
    queueTime =
        seconds("djs.job.queue", "From the job being queued to a worker claiming it", meter);
    runTime = seconds("djs.job.duration", "From claim to recorded result, by outcome", meter);
  }

  static Telemetry of(OpenTelemetry otel) {
    return new Telemetry(otel, () -> {});
  }

  static Telemetry start(Settings s, String workerId) {
    if (System.getenv().getOrDefault("OTEL_EXPORTER_OTLP_ENDPOINT", "").isEmpty()) {
      return of(OpenTelemetry.noop());
    }
    Map<String, String> defaults = new HashMap<>(); // OTEL_* variables win over these
    defaults.put("otel.exporter.otlp.protocol", "http/protobuf");
    defaults.put("otel.exporter.otlp.timeout", "2000");
    defaults.put("otel.logs.exporter", "none"); // logs are collected from stdout
    // Sent every 200 ms, because a killed worker loses the spans it has not sent yet.
    defaults.put("otel.bsp.schedule.delay", "200");
    defaults.put("otel.bsp.max.queue.size", "8192");
    defaults.put("otel.metric.export.interval", "5000");
    var sdk =
        AutoConfiguredOpenTelemetrySdk.builder()
            .disableShutdownHook() // closed by Main, after the last job
            .addPropertiesSupplier(() -> defaults)
            .addResourceCustomizer(
                (resource, config) ->
                    resource.toBuilder()
                        .put("service.name", "worker-java")
                        .put("service.version", s.serviceVersion())
                        .put("service.instance.id", workerId)
                        .build())
            .build()
            .getOpenTelemetrySdk();
    return new Telemetry(sdk, sdk);
  }

  /** The trace a message belongs to. Without a valid header, a new trace starts. */
  static Context contextOf(Headers headers) {
    return W3CTraceContextPropagator.getInstance().extract(Context.root(), headers, HEADERS);
  }

  static Attributes attributes(Job job, String workerId) {
    return Attributes.of(
        JOB_ID,
        job.id().toString(),
        JOB_TYPE,
        job.type(),
        ATTEMPT,
        (long) job.attempt(),
        WORKER_ID,
        workerId);
  }

  void gauge(String name, String description, Consumer<ObservableLongMeasurement> read) {
    var unused =
        meter.gaugeBuilder(name).setDescription(description).ofLongs().buildWithCallback(read);
  }

  private static DoubleHistogram seconds(String name, String description, Meter meter) {
    return meter
        .histogramBuilder(name)
        .setUnit("s")
        .setDescription(description)
        .setExplicitBucketBoundariesAdvice(SECONDS)
        .build();
  }

  @Override
  public void close() {
    try {
      sdk.close();
    } catch (Exception e) {
      org.slf4j.LoggerFactory.getLogger(Telemetry.class).warn("telemetry not closed", e);
    }
  }
}
