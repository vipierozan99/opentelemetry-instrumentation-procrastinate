"""Unit tests for ProcrastinateAppInstrumentor.

Uses an InMemoryConnector so no real database is needed.
Lock exclusion and abort behaviour are not tested here — only that
spans, attributes, and metrics are emitted correctly.
"""

import asyncio
from collections.abc import Sequence

import procrastinate
import procrastinate.worker
import pytest
from opentelemetry.sdk.metrics import MeterProvider
from opentelemetry.sdk.metrics._internal.point import HistogramDataPoint, NumberDataPoint
from opentelemetry.sdk.metrics.export import InMemoryMetricReader
from opentelemetry.sdk.trace import ReadableSpan, TracerProvider
from opentelemetry.sdk.trace.export import SimpleSpanProcessor
from opentelemetry.sdk.trace.export.in_memory_span_exporter import InMemorySpanExporter
from opentelemetry.semconv._incubating.attributes.messaging_attributes import (
    MESSAGING_BATCH_MESSAGE_COUNT,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_MESSAGE_ID,
    MESSAGING_OPERATION_NAME,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
)
from opentelemetry.trace import SpanKind, get_tracer
from opentelemetry.trace.status import StatusCode
from procrastinate.jobs import Job
from procrastinate.testing import InMemoryConnector

from opentelemetry.instrumentation.procrastinate import (
    BATCH_SEND_SPAN_NAME,
    OTEL_CARRIER_KEY,
    ProcrastinateAppInstrumentor,
    _run_defer_with_spans_async,
    _run_defer_with_spans_sync,
)

# ---------------------------------------------------------------------------
# Fixtures
# ---------------------------------------------------------------------------


@pytest.fixture
def span_exporter() -> InMemorySpanExporter:
    return InMemorySpanExporter()


@pytest.fixture
def tracer_provider(span_exporter: InMemorySpanExporter) -> TracerProvider:
    provider = TracerProvider()
    provider.add_span_processor(SimpleSpanProcessor(span_exporter))
    return provider


@pytest.fixture
def metric_reader() -> InMemoryMetricReader:
    return InMemoryMetricReader()


@pytest.fixture
def meter_provider(metric_reader: InMemoryMetricReader) -> MeterProvider:
    return MeterProvider(metric_readers=[metric_reader])


@pytest.fixture
def app() -> procrastinate.App:
    return procrastinate.App(connector=InMemoryConnector())


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _find_metric(reader: InMemoryMetricReader, name: str):
    data = reader.get_metrics_data()
    if data is None:
        return None
    for rm in data.resource_metrics:
        for sm in rm.scope_metrics:
            for metric in sm.metrics:
                if metric.name == name:
                    return metric
    return None


async def _run(app: procrastinate.App, queues: list[str]) -> None:
    """Run the worker until the queue is drained."""
    await app.run_worker_async(queues=queues, wait=False, install_signal_handlers=False)


def _batch_send_spans(spans: Sequence[ReadableSpan]) -> tuple[ReadableSpan, list[ReadableSpan]]:
    batch_span = next(s for s in spans if s.name == BATCH_SEND_SPAN_NAME)
    create_spans = [s for s in spans if s.name.endswith(" create")]
    return batch_span, create_spans


def _assert_batch_send_structure(
    batch_span: ReadableSpan,
    create_spans: list[ReadableSpan],
    *,
    message_count: int,
    parent_span: ReadableSpan | None = None,
    expect_ok: bool = True,
    expected_destinations: set[str] | None = None,
) -> None:
    assert len(create_spans) == message_count
    assert batch_span.kind == SpanKind.PRODUCER
    batch_attrs = batch_span.attributes
    assert batch_attrs is not None
    assert batch_attrs[MESSAGING_SYSTEM] == "procrastinate"
    assert batch_attrs[MESSAGING_OPERATION_TYPE] == "send"
    assert batch_attrs[MESSAGING_BATCH_MESSAGE_COUNT] == message_count
    assert MESSAGING_DESTINATION_NAME not in batch_attrs
    assert len(batch_span.links) == 0

    batch_context = batch_span.context
    assert batch_context is not None
    if parent_span is not None:
        parent_context = parent_span.context
        batch_parent = batch_span.parent
        assert parent_context is not None
        assert batch_parent is not None
        assert batch_parent.span_id == parent_context.span_id

    if expect_ok:
        assert batch_span.status.status_code in (StatusCode.UNSET, StatusCode.OK)
        assert not any(e.name == "exception" for e in batch_span.events)
    else:
        assert batch_span.status.status_code == StatusCode.ERROR
        assert any(e.name == "exception" for e in batch_span.events)

    destinations: set[str] = set()
    for create_span in create_spans:
        assert create_span.kind == SpanKind.INTERNAL
        create_attrs = create_span.attributes
        assert create_attrs is not None
        assert create_attrs[MESSAGING_SYSTEM] == "procrastinate"
        assert create_attrs[MESSAGING_OPERATION_TYPE] == "create"
        assert MESSAGING_DESTINATION_NAME in create_attrs
        destinations.add(str(create_attrs[MESSAGING_DESTINATION_NAME]))
        assert create_span.name == f"{create_attrs[MESSAGING_DESTINATION_NAME]} create"

        create_parent = create_span.parent
        create_context = create_span.context
        assert create_parent is not None
        assert create_context is not None
        assert create_parent.span_id == batch_context.span_id
        assert create_context.trace_id == batch_context.trace_id

        if expect_ok:
            assert create_span.status.status_code == StatusCode.OK
            assert MESSAGING_MESSAGE_ID in create_attrs
            assert not any(e.name == "exception" for e in create_span.events)
        else:
            assert create_span.status.status_code in (StatusCode.UNSET, StatusCode.OK)
            assert MESSAGING_MESSAGE_ID not in create_attrs
            assert not any(e.name == "exception" for e in create_span.events)

    if expected_destinations is not None:
        assert destinations == expected_destinations


def _job(queue: str, task_name: str) -> Job:
    return Job(
        queue=queue,
        task_name=task_name,
        lock=None,
        queueing_lock=None,
        task_kwargs={},
    )


# ---------------------------------------------------------------------------
# Tracing — span shape and status
# ---------------------------------------------------------------------------


async def test_successful_job_creates_consumer_span_with_ok_status(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def good() -> None:
        pass

    await good.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    assert span.name == "process q"
    assert span.kind == SpanKind.CONSUMER
    assert span.status.status_code == StatusCode.OK


async def test_failed_job_creates_error_span_with_recorded_exception(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def bad() -> None:
        raise ValueError("boom")

    await bad.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 1
    span = spans[0]
    assert span.status.status_code == StatusCode.ERROR
    assert any(e.name == "exception" and "boom" in str(e.attributes) for e in span.events)


# ---------------------------------------------------------------------------
# Tracing — attributes
# ---------------------------------------------------------------------------


async def test_span_carries_messaging_semconv_attributes(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="myqueue")
    async def my_task() -> None:
        pass

    await my_task.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["myqueue"])

    attrs = span_exporter.get_finished_spans()[0].attributes
    assert attrs is not None
    assert attrs[MESSAGING_SYSTEM] == "procrastinate"
    assert attrs[MESSAGING_OPERATION_TYPE] == "process"
    assert attrs[MESSAGING_OPERATION_NAME] == "process"
    assert attrs[MESSAGING_DESTINATION_NAME] == "myqueue"
    assert MESSAGING_MESSAGE_ID in attrs  # assigned by InMemoryConnector


async def test_span_carries_procrastinate_attributes(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    await my_task.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    attrs = span_exporter.get_finished_spans()[0].attributes
    assert attrs is not None
    assert "my_task" in str(attrs["procrastinate.task.name"])
    assert attrs["procrastinate.job.attempts"] == 0
    assert "procrastinate.job.priority" in attrs


async def test_lock_attribute_present_when_job_has_lock(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def locked_task() -> None:
        pass

    await locked_task.configure(lock="my-lock").defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    attrs = span_exporter.get_finished_spans()[0].attributes
    assert attrs is not None
    assert attrs["procrastinate.job.lock"] == "my-lock"


async def test_lock_attribute_absent_when_job_has_no_lock(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def unlocked_task() -> None:
        pass

    await unlocked_task.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    attrs = span_exporter.get_finished_spans()[0].attributes
    assert attrs is not None
    assert "procrastinate.job.lock" not in attrs


# ---------------------------------------------------------------------------
# Metrics
# ---------------------------------------------------------------------------


async def test_active_jobs_metric_tracks_concurrency(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    metric_reader: InMemoryMetricReader,
) -> None:
    """active_jobs tracks 2 → 1 → 0 as jobs are released one at a time.

    One Barrier(2) per job: job parks as party 1, test releases as party 2.
    The metric itself is polled for synchronisation: active_jobs.add(-1) happens
    asynchronously (after procrastinate's own DB finalisation), so we spin on
    the metric value rather than a local counter.
    """
    barriers = {i: asyncio.Barrier(2) for i in range(2)}

    @app.task(queue="q")
    async def job(n: int) -> None:
        await barriers[n].wait()

    await job.defer_async(n=0)
    await job.defer_async(n=1)
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    worker_task = asyncio.create_task(
        app.run_worker_async(queues=["q"], wait=False, install_signal_handlers=False, concurrency=2)
    )

    def _active_jobs() -> int:
        metric = _find_metric(metric_reader, "procrastinate.worker.active_jobs")
        if metric is None:
            return 0
        point = next((p for p in metric.data.data_points if isinstance(p, NumberDataPoint)), None)
        return int(point.value) if point is not None else 0

    # Spin until both jobs are started
    while _active_jobs() != 2:
        await asyncio.sleep(0)
    assert _active_jobs() == 2

    # Release job 0 (test = party 2); spin until OTel confirms the decrement
    await barriers[0].wait()
    while _active_jobs() != 1:
        await asyncio.sleep(0)
    assert _active_jobs() == 1

    # Release job 1 and drain the worker
    await barriers[1].wait()
    await worker_task
    assert _active_jobs() == 0


async def test_jobs_total_increments_with_succeeded_label(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    metric_reader: InMemoryMetricReader,
) -> None:
    @app.task(queue="q")
    async def good() -> None:
        pass

    await good.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    metric = _find_metric(metric_reader, "procrastinate.worker.jobs.total")
    assert metric is not None
    points = metric.data.data_points
    assert len(points) == 1
    point = points[0]
    assert isinstance(point, NumberDataPoint)
    assert point.value == 1
    assert point.attributes is not None
    assert point.attributes["procrastinate.job.outcome"] == "succeeded"


async def test_jobs_total_increments_with_error_label_on_failure(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    metric_reader: InMemoryMetricReader,
) -> None:
    @app.task(queue="q")
    async def bad() -> None:
        raise RuntimeError("oops")

    await bad.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    metric = _find_metric(metric_reader, "procrastinate.worker.jobs.total")
    assert metric is not None
    points = metric.data.data_points
    assert len(points) == 1
    point = points[0]
    assert isinstance(point, NumberDataPoint)
    assert point.value == 1
    assert point.attributes is not None
    assert point.attributes["procrastinate.job.outcome"] == "error"


async def test_job_duration_records_non_negative_value(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    metric_reader: InMemoryMetricReader,
) -> None:
    @app.task(queue="q")
    async def good() -> None:
        pass

    await good.defer_async()
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await _run(app, ["q"])

    metric = _find_metric(metric_reader, "procrastinate.worker.job.duration")
    assert metric is not None
    points = metric.data.data_points
    assert len(points) == 1
    point = points[0]
    assert isinstance(point, HistogramDataPoint)
    assert point.count == 1
    assert point.sum >= 0


# ---------------------------------------------------------------------------
# Uninstrument
# ---------------------------------------------------------------------------


def test_uninstrument_worker_removes_sentinel_attributes(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
) -> None:
    w = procrastinate.worker.Worker(app=app, queues=["q"])
    ProcrastinateAppInstrumentor.instrument_worker(
        w, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    assert hasattr(w, "_otel_original_process_job")
    assert hasattr(w, "_otel_original_log_outcome")

    ProcrastinateAppInstrumentor.uninstrument_worker(w)
    assert not hasattr(w, "_otel_original_process_job")
    assert not hasattr(w, "_otel_original_log_outcome")


async def test_uninstrument_app_produces_no_spans(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def good() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    ProcrastinateAppInstrumentor.uninstrument_app(app)

    await good.defer_async()
    assert len(span_exporter.get_finished_spans()) == 0
    await _run(app, ["q"])
    assert len(span_exporter.get_finished_spans()) == 0


# ---------------------------------------------------------------------------
# Class-level _instrument / _uninstrument
# ---------------------------------------------------------------------------


async def test_class_level_instrument_creates_spans_for_all_apps(
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    instrumentor = ProcrastinateAppInstrumentor()
    instrumentor.instrument(tracer_provider=tracer_provider, meter_provider=meter_provider)
    try:
        new_app = procrastinate.App(connector=InMemoryConnector())

        @new_app.task(queue="q")
        async def good() -> None:
            pass

        await good.defer_async()
        await _run(new_app, ["q"])

        spans = span_exporter.get_finished_spans()
        assert len(spans) == 1
        assert spans[0].status.status_code == StatusCode.OK
    finally:
        instrumentor.uninstrument()


# ---------------------------------------------------------------------------
# JobManager — producer spans
# ---------------------------------------------------------------------------


async def test_instrument_app_also_instruments_job_manager(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_app(app, tracer_provider=tracer_provider)
    await my_task.defer_async()

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=1,
        expected_destinations={"q"},
    )


async def test_defer_job_async_creates_send_producer_span(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="myqueue")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    await my_task.defer_async()

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 2
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=1,
        expected_destinations={"myqueue"},
    )
    create_attrs = create_spans[0].attributes
    assert create_attrs is not None
    assert "my_task" in str(create_attrs[MESSAGING_OPERATION_NAME])


async def test_batch_defer_jobs_async_creates_send_and_per_message_create_spans(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    await my_task.batch_defer_async({}, {})

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 3
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=2,
        expected_destinations={"q"},
    )


async def test_heterogeneous_batch_uses_same_span_structure_as_homogeneous_batch(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q1", name="task_a")
    async def task_a() -> None:
        pass

    @app.task(queue="q2", name="task_b")
    async def task_b() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    await app.job_manager.batch_defer_jobs_async([
        _job("q1", "task_a"),
        _job("q2", "task_b"),
    ])

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 3
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=2,
        expected_destinations={"q1", "q2"},
    )
    task_names = {
        span.attributes[MESSAGING_OPERATION_NAME]
        for span in create_spans
        if span.attributes is not None
    }
    assert task_names == {"task_a", "task_b"}


def test_sync_batch_defer_jobs_produces_same_trace_structure(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    my_task.batch_defer({}, {})

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 3
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=2,
        expected_destinations={"q"},
    )


async def test_batch_defer_injects_distinct_otel_carrier_per_job(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    await my_task.batch_defer_async({}, {})

    stored_jobs = list(await app.job_manager.list_jobs_async())
    assert len(stored_jobs) == 2
    carriers = [job.task_kwargs[OTEL_CARRIER_KEY] for job in stored_jobs]
    assert all(isinstance(carrier, dict) and carrier for carrier in carriers)
    assert carriers[0] != carriers[1]


async def test_carrier_traceparent_matches_create_spans(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    """The carrier injected into each job must reference that job's create span,
    not the parent batch-send span.  We parse the W3C traceparent directly so
    the assertion does not rely on the full worker stack."""

    @app.task(queue="q")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    await my_task.batch_defer_async({}, {})

    spans = span_exporter.get_finished_spans()
    _, create_spans = _batch_send_spans(spans)

    # Collect the hex span_ids of all create spans.
    create_span_ids = {
        format(s.context.span_id, "016x") for s in create_spans if s.context is not None
    }
    assert len(create_span_ids) == 2  # one per deferred job

    # Extract the span_id from each job's W3C traceparent carrier.
    # Format: "00-<trace_id:32x>-<span_id:16x>-<flags:02x>"
    stored_jobs = list(await app.job_manager.list_jobs_async())
    carrier_span_ids = set()
    for job in stored_jobs:
        carrier = job.task_kwargs[OTEL_CARRIER_KEY]
        assert isinstance(carrier, dict) and carrier, "carrier must be a non-empty dict"
        traceparent = str(carrier["traceparent"])
        parts = traceparent.split("-")
        assert len(parts) == 4, f"malformed traceparent: {carrier['traceparent']!r}"
        carrier_span_ids.add(parts[2])  # span_id field

    assert carrier_span_ids == create_span_ids


async def test_batch_send_failure_records_exception_on_batch_span_only(
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    tracer = get_tracer("test", tracer_provider=tracer_provider)
    jobs_to_defer = [_job("q", "my_task"), _job("q", "my_task")]

    def failing_sync(jobs: list[Job], connection: object | None = None) -> list[Job]:
        raise RuntimeError("defer failed")

    with pytest.raises(RuntimeError, match="defer failed"):
        _run_defer_with_spans_sync(tracer, jobs_to_defer, failing_sync, None)

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 3
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=2,
        expect_ok=False,
        expected_destinations={"q"},
    )
    assert "defer failed" in str(
        next(e for e in batch_span.events if e.name == "exception").attributes
    )


async def test_batch_send_failure_async_records_exception_on_batch_span_only(
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    tracer = get_tracer("test", tracer_provider=tracer_provider)
    jobs_to_defer = [_job("q", "my_task")]

    async def failing_async(jobs: list[Job], connection: object | None = None) -> list[Job]:
        raise RuntimeError("async defer failed")

    with pytest.raises(RuntimeError, match="async defer failed"):
        await _run_defer_with_spans_async(tracer, jobs_to_defer, failing_async, None)

    spans = span_exporter.get_finished_spans()
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=1,
        expect_ok=False,
        expected_destinations={"q"},
    )


async def test_batch_end_to_end_links_each_consumer_to_its_create_span(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task(n: int) -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await my_task.batch_defer_async({"n": 1}, {"n": 2})
    await _run(app, ["q"])

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 5
    batch_span, create_spans = _batch_send_spans(spans)
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=2,
        expected_destinations={"q"},
    )
    process_spans = [s for s in spans if s.name == "process q"]
    assert len(process_spans) == 2
    linked_create_span_ids: set[int] = set()
    for process_span in process_spans:
        assert process_span.kind == SpanKind.CONSUMER
        assert process_span.status.status_code == StatusCode.OK
        assert len(process_span.links) == 1
        link_context = process_span.links[0].context
        assert link_context is not None
        matching_create = next(
            create_span
            for create_span in create_spans
            if create_span.context is not None
            and link_context.span_id == create_span.context.span_id
        )
        create_context = matching_create.context
        assert create_context is not None
        assert link_context.trace_id == create_context.trace_id
        linked_create_span_ids.add(create_context.span_id)

        process_attrs = process_span.attributes
        create_attrs = matching_create.attributes
        assert process_attrs is not None
        assert create_attrs is not None
        assert process_attrs[MESSAGING_MESSAGE_ID] == create_attrs[MESSAGING_MESSAGE_ID]

    assert len(linked_create_span_ids) == len(create_spans)


async def test_end_to_end_trace_propagation_links_consumer_to_producer(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    tracer = get_tracer("test", tracer_provider=tracer_provider)
    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )

    with tracer.start_as_current_span("api_request"):
        await my_task.defer_async()

    await _run(app, ["q"])

    spans = span_exporter.get_finished_spans()
    assert len(spans) == 4
    api_span = next(s for s in spans if s.name == "api_request")
    batch_span, create_spans = _batch_send_spans(spans)
    process_span = next(s for s in spans if s.name == "process q")
    _assert_batch_send_structure(
        batch_span,
        create_spans,
        message_count=1,
        parent_span=api_span,
        expected_destinations={"q"},
    )
    create_span = create_spans[0]
    create_context = create_span.context
    assert create_context is not None
    assert len(process_span.links) == 1
    link_context = process_span.links[0].context
    assert link_context is not None
    assert link_context.trace_id == create_context.trace_id
    assert link_context.span_id == create_context.span_id


async def test_carrier_stripped_before_task_execution(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q", pass_context=True)
    async def my_task(ctx, body: dict) -> None:
        assert body == {"value": 1}

    ProcrastinateAppInstrumentor.instrument_app(
        app, tracer_provider=tracer_provider, meter_provider=meter_provider
    )
    await my_task.defer_async(body={"value": 1})
    await _run(app, ["q"])

    process_spans = [s for s in span_exporter.get_finished_spans() if s.name == "process q"]
    assert len(process_spans) == 1
    assert process_spans[0].status.status_code == StatusCode.OK


async def test_uninstrument_job_manager_produces_no_send_spans(
    app: procrastinate.App,
    tracer_provider: TracerProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    @app.task(queue="q")
    async def my_task() -> None:
        pass

    ProcrastinateAppInstrumentor.instrument_job_manager(
        app.job_manager, tracer_provider=tracer_provider
    )
    ProcrastinateAppInstrumentor.uninstrument_job_manager(app.job_manager)

    await my_task.defer_async()

    assert len(span_exporter.get_finished_spans()) == 0


async def test_class_level_uninstrument_restores_original_worker_method(
    tracer_provider: TracerProvider,
    meter_provider: MeterProvider,
    span_exporter: InMemorySpanExporter,
) -> None:
    instrumentor = ProcrastinateAppInstrumentor()
    instrumentor.instrument(tracer_provider=tracer_provider, meter_provider=meter_provider)
    instrumentor.uninstrument()

    new_app = procrastinate.App(connector=InMemoryConnector())

    @new_app.task(queue="q")
    async def good() -> None:
        pass

    await good.defer_async()
    await _run(new_app, ["q"])

    assert len(span_exporter.get_finished_spans()) == 0
    assert not hasattr(instrumentor, "_original_app_worker")
