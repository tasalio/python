"""OpenTelemetry: tasalio.otel.setup() sends the OTel SDK's spans to Tasalio, with Tasalio identity on them.

It uses the tracer provider the app registered, or registers one, and turns on every OpenTelemetry
instrumentation package that is installed (opentelemetry-instrumentation-requests, -django, -psycopg,
-sqlalchemy, -redis, the GenAI ones and so on). Tasalio's own request and HTTP spans step aside so
nothing is traced twice.
"""
from __future__ import annotations

from typing import Any

from ._client import Client
from ._normalize import fnv1a, reduce_span_urls
from ._transport import SPANS, otlp_attributes

__all__ = ["setup"]


def setup(client: Client | None = None, instrument: bool = True) -> bool:
    """True when OpenTelemetry spans now reach Tasalio."""
    from . import _ensure

    client = client or _ensure()
    if not attach(client, create=True):
        return False
    if instrument:
        from importlib.metadata import entry_points

        for entry in entry_points(group="opentelemetry_instrumentor"):
            try:
                instrumentor = entry.load()()
                if not instrumentor.is_instrumented_by_opentelemetry:
                    instrumentor.instrument()
            except Exception as error:
                client._say("debug", f"otel:{entry.name}", f"OpenTelemetry instrumentation {entry.name} was not turned on: {error!r}")
    return True


def attach(client: Client, create: bool) -> bool:
    try:
        if not client._active or client._otel_tracer is not None:
            return client._otel_tracer is not None
        from opentelemetry import trace
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.trace.export import SimpleSpanProcessor

        provider: Any = trace.get_tracer_provider()
        if not isinstance(provider, TracerProvider):
            if not create:
                return False
            provider = TracerProvider(sampler=_sampler(client))
            trace.set_tracer_provider(provider)
        provider.add_span_processor(_identity(client))
        provider.add_span_processor(SimpleSpanProcessor(_exporter(client)))
        client._otel_tracer = trace.get_tracer("tasalio")
        return True
    except Exception as error:
        client._say("warn", "otel", f"OpenTelemetry could not be wired to Tasalio: {error!r}")
        return False


def current_ids() -> tuple[str, str] | None:
    from opentelemetry import trace

    context = trace.get_current_span().get_span_context()
    return (format(context.trace_id, "032x"), format(context.span_id, "016x")) if context.is_valid else None


def annotate(client: Client) -> None:
    """Puts the scope's identity on the OTel span that is current, when OTel made the request span."""
    try:
        from opentelemetry import trace

        span = trace.get_current_span()
        if span.is_recording():
            span.set_attributes(client._identity_attributes(client._scope()))
    except Exception:
        pass


def _sampler(client: Client) -> Any:
    from opentelemetry import trace
    from opentelemetry.sdk.trace.sampling import Decision, Sampler, SamplingResult

    class TasalioSampler(Sampler):
        def should_sample(self, parent_context: Any, trace_id: int, name: str, *args: Any, **kwargs: Any) -> SamplingResult:
            parent = trace.get_current_span(parent_context).get_span_context()
            keep = parent.trace_flags.sampled if parent.is_valid else client._unsampled or fnv1a(format(trace_id, "032x")) < client.rates["traces"]
            return SamplingResult(Decision.RECORD_AND_SAMPLE if keep else Decision.DROP)

        def get_description(self) -> str:
            return "TasalioSampler"

    return TasalioSampler()


def _identity(client: Client) -> Any:
    from opentelemetry.sdk.trace import SpanProcessor

    class IdentityProcessor(SpanProcessor):
        def on_start(self, span: Any, parent_context: Any = None) -> None:
            try:
                span.set_attributes(client._identity_attributes(client._scope()))
            except Exception:
                pass

    return IdentityProcessor()


def _exporter(client: Client) -> Any:
    from opentelemetry.sdk.trace.export import SpanExporter, SpanExportResult

    class TasalioExporter(SpanExporter):
        def export(self, spans: Any) -> SpanExportResult:
            for span in spans:
                try:
                    context, parent = span.get_span_context(), span.parent
                    otlp: dict[str, Any] = {
                        "traceId": format(context.trace_id, "032x"), "spanId": format(context.span_id, "016x"),
                        "name": span.name, "kind": span.kind.value + 1,
                        "startTimeUnixNano": str(span.start_time), "endTimeUnixNano": str(span.end_time),
                        "attributes": otlp_attributes(client._attr_norm.props(reduce_span_urls(dict(span.attributes or {})))),
                        "status": {"code": span.status.status_code.value, **({"message": span.status.description} if span.status.description else {})},
                    }
                    if parent is not None:
                        otlp["parentSpanId"] = format(parent.span_id, "016x")
                    client._enqueue(SPANS, "span", otlp)
                except Exception as error:
                    client._say("debug", "otel:export", f"an OpenTelemetry span could not be converted: {error!r}")
            return SpanExportResult.SUCCESS

    return TasalioExporter()
