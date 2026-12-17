"""Traces and metrics, sent over OTLP to OTEL_EXPORTER_OTLP_ENDPOINT.

Without that variable nothing is recorded or sent. The other standard OTEL_* variables
also work; OTEL_TRACES_SAMPLER and OTEL_TRACES_SAMPLER_ARG set the share of jobs traced.

One job is one trace. The trace context is stored with the job, so it survives waiting
in the outbox, retries and crashed workers.
"""

import os
from collections.abc import Callable, Mapping

from opentelemetry import metrics, trace
from opentelemetry.context import Context
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics.export import PeriodicExportingMetricReader
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor
from opentelemetry.trace.propagation.tracecontext import TraceContextTextMapPropagator

tracer = trace.get_tracer("djs")
meter = metrics.get_meter("djs")

# Bucket limits in seconds, fine around the 100 ms pickup target. The Java worker uses the same.
SECONDS = [
    *(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.15, 0.25, 0.5),
    *(1, 2.5, 5, 10, 30, 60, 300),
]

# FastAPI records request spans and metrics itself. Leave out health checks and inner steps.
HTTP_TELEMETRY = {
    "operation_spans": False,
    "exclude": lambda scope: scope["path"] in ("/healthz", "/readyz"),
}

_W3C = TraceContextTextMapPropagator()


def setup_telemetry(service: str, version: str, instance: str) -> Callable[[], None]:
    """Start sending. Returns a blocking function that sends what is left."""
    if not os.environ.get("OTEL_EXPORTER_OTLP_ENDPOINT"):
        return lambda: None
    resource = Resource.create(
        {"service.name": service, "service.version": version, "service.instance.id": instance}
    )
    traces = TracerProvider(resource=resource, shutdown_on_exit=False)
    # Sent every 200 ms, because a killed worker loses the spans it has not sent yet.
    traces.add_span_processor(
        BatchSpanProcessor(
            OTLPSpanExporter(timeout=2), schedule_delay_millis=200, max_queue_size=8192
        )
    )
    trace.set_tracer_provider(traces)
    reader = PeriodicExportingMetricReader(
        OTLPMetricExporter(timeout=2), export_interval_millis=5000
    )
    readings = MeterProvider([reader], resource=resource, shutdown_on_exit=False)
    metrics.set_meter_provider(readings)

    def shutdown() -> None:
        traces.shutdown()
        readings.shutdown(timeout_millis=3000)

    return shutdown


def inject(context: Context | None = None) -> dict[str, str]:
    """The W3C headers for a context, or for the current span."""
    carrier: dict[str, str] = {}
    _W3C.inject(carrier, context)
    return carrier


def extract(carrier: Mapping[str, str] | None) -> Context:
    """Never uses the current span: without valid headers, a new trace starts."""
    return _W3C.extract(carrier or {}, Context())


def nanos(at) -> int:
    """A datetime as the integer nanoseconds that spans use."""
    return int(at.timestamp() * 1_000_000) * 1000
