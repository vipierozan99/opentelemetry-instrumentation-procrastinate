import functools
import time
import types
from types import TracebackType
from typing import Any, Literal, Self, Unpack

from opentelemetry.instrumentation.instrumentor import BaseInstrumentor
from opentelemetry.metrics import MeterProvider, get_meter
from opentelemetry.sdk.trace import ReadableSpan
from opentelemetry.semconv._incubating.attributes.messaging_attributes import (
    MESSAGING_BATCH_MESSAGE_COUNT,
    MESSAGING_CLIENT_ID,
    MESSAGING_DESTINATION_NAME,
    MESSAGING_MESSAGE_ID,
    MESSAGING_OPERATION_NAME,
    MESSAGING_OPERATION_TYPE,
    MESSAGING_SYSTEM,
)
from opentelemetry.trace import (
    Link,
    Span,
    SpanKind,
    TracerProvider,
    get_current_span,
    get_tracer,
)
from opentelemetry.trace.status import Status, StatusCode

import procrastinate
from opentelemetry import propagate, trace
from procrastinate import job_context, jobs, worker
from procrastinate.app import WorkerOptions
from procrastinate.manager import JobManager

OTEL_CARRIER_KEY = "_otel"
BATCH_SEND_SPAN_NAME = "procrastinate batch send"

_ORIGINAL_WORKER = "_otel_original_worker"
_ORIGINAL_LOG_OUTCOME = "_otel_original_log_outcome"
_ORIGINAL_PROCESS_JOB = "_otel_original_process_job"
_ORIGINAL_BATCH_DEFER_ASYNC = "_otel_original_batch_defer_jobs_async"
_ORIGINAL_BATCH_DEFER = "_otel_original_batch_defer_jobs"


class ProcrastinateAppInstrumentor(BaseInstrumentor):
    def instrumentation_dependencies(self):
        return ("procrastinate >= 3.0",)

    def _instrument(self, **kwargs: Any) -> None:
        tracer_provider: TracerProvider | None = kwargs.get("tracer_provider")
        meter_provider: MeterProvider | None = kwargs.get("meter_provider")

        self._original_app_worker = procrastinate.App._worker  # type: ignore[attr-defined]
        _original = self._original_app_worker

        @functools.wraps(_original)
        def _worker_patched(
            app_self: procrastinate.App, **kw: Unpack[WorkerOptions]
        ) -> worker.Worker:
            return ProcrastinateAppInstrumentor.instrument_worker(
                _original(app_self, **kw),
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
            )

        procrastinate.App._worker = _worker_patched  # type: ignore[method-assign]

    def _uninstrument(self, **kwargs: Any) -> None:
        original = getattr(self, "_original_app_worker", None)
        if original is not None:
            procrastinate.App._worker = original  # type: ignore[method-assign]
            del self._original_app_worker  # type: ignore[attr-defined]

    @staticmethod
    def instrument_app(
        app: procrastinate.App,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
    ) -> None:
        _original_worker = app._worker
        setattr(app, _ORIGINAL_WORKER, _original_worker)

        def _worker_patched(
            self: procrastinate.App, **kwargs: Unpack[WorkerOptions]
        ) -> worker.Worker:
            final_kwargs: WorkerOptions = {**self.worker_defaults, **kwargs}
            return ProcrastinateAppInstrumentor.instrument_worker(
                worker.Worker(app=self, **final_kwargs),
                tracer_provider=tracer_provider,
                meter_provider=meter_provider,
            )

        app._worker = types.MethodType(functools.wraps(_original_worker)(_worker_patched), app)
        ProcrastinateAppInstrumentor.instrument_job_manager(
            app.job_manager, tracer_provider=tracer_provider
        )

    @staticmethod
    def uninstrument_app(app: procrastinate.App) -> None:
        original = getattr(app, _ORIGINAL_WORKER, None)
        if original is not None:
            app._worker = original
            delattr(app, _ORIGINAL_WORKER)
        ProcrastinateAppInstrumentor.uninstrument_job_manager(app.job_manager)

    @staticmethod
    def instrument_job_manager(
        job_manager: JobManager,
        tracer_provider: TracerProvider | None = None,
    ) -> None:
        if getattr(job_manager, _ORIGINAL_BATCH_DEFER_ASYNC, None) is not None:
            return

        tracer = get_tracer(__name__, procrastinate.__version__, tracer_provider)
        _original_batch_defer_async = job_manager.batch_defer_jobs_async
        _original_batch_defer = job_manager.batch_defer_jobs

        async def _batch_defer_jobs_async_patched(
            self: JobManager, jobs: list[jobs.Job], connection: Any | None = None
        ) -> list[jobs.Job]:
            return await _run_defer_with_spans_async(
                tracer, jobs, _original_batch_defer_async, connection
            )

        def _batch_defer_jobs_patched(
            self: JobManager, jobs: list[jobs.Job], connection: Any | None = None
        ) -> list[jobs.Job]:
            return _run_defer_with_spans_sync(tracer, jobs, _original_batch_defer, connection)

        job_manager.batch_defer_jobs_async = types.MethodType(
            functools.wraps(_original_batch_defer_async)(_batch_defer_jobs_async_patched),
            job_manager,
        )
        job_manager.batch_defer_jobs = types.MethodType(
            functools.wraps(_original_batch_defer)(_batch_defer_jobs_patched),
            job_manager,
        )
        setattr(job_manager, _ORIGINAL_BATCH_DEFER_ASYNC, _original_batch_defer_async)
        setattr(job_manager, _ORIGINAL_BATCH_DEFER, _original_batch_defer)

    @staticmethod
    def uninstrument_job_manager(job_manager: JobManager) -> None:
        orig_async = getattr(job_manager, _ORIGINAL_BATCH_DEFER_ASYNC, None)
        if orig_async is not None:
            job_manager.batch_defer_jobs_async = orig_async
            delattr(job_manager, _ORIGINAL_BATCH_DEFER_ASYNC)

        orig_sync = getattr(job_manager, _ORIGINAL_BATCH_DEFER, None)
        if orig_sync is not None:
            job_manager.batch_defer_jobs = orig_sync
            delattr(job_manager, _ORIGINAL_BATCH_DEFER)

    @staticmethod
    def instrument_worker(
        worker_instance: worker.Worker,
        tracer_provider: TracerProvider | None = None,
        meter_provider: MeterProvider | None = None,
    ) -> worker.Worker:
        tracer = get_tracer(__name__, procrastinate.__version__, tracer_provider)
        meter = get_meter(__name__, procrastinate.__version__, meter_provider)

        active_jobs = meter.create_up_down_counter(
            name="procrastinate.worker.active_jobs",
            unit="{job}",
            description="Number of jobs currently being processed by the worker.",
        )
        job_duration = meter.create_histogram(
            name="procrastinate.worker.job.duration",
            unit="s",
            description="Duration of job processing from dispatch to completion.",
        )
        jobs_total = meter.create_counter(
            name="procrastinate.worker.jobs.total",
            unit="{job}",
            description="Total number of jobs completed, tagged by outcome.",
        )

        # _process_job swallows all task exceptions; _log_job_outcome is the
        # only place where the final status and exception are available
        _original_log_outcome = worker_instance._log_job_outcome

        def _capturing_log_outcome(
            self: worker.Worker,
            status: jobs.Status,
            context: job_context.JobContext,
            job_result: job_context.JobResult | None,
            job_retry: Any,
            exc_info: bool | BaseException = False,
        ) -> None:
            span = get_current_span()
            if span.is_recording():
                if isinstance(exc_info, BaseException):
                    span.record_exception(exc_info)
                if status in (jobs.Status.FAILED, jobs.Status.ABORTED):
                    span.set_status(Status(StatusCode.ERROR))
                else:
                    span.set_status(Status(StatusCode.OK))
            return _original_log_outcome(
                status=status,
                context=context,
                job_result=job_result,
                job_retry=job_retry,
                exc_info=exc_info,
            )

        worker_instance._log_job_outcome = types.MethodType(
            functools.wraps(_original_log_outcome)(_capturing_log_outcome),
            worker_instance,
        )
        setattr(worker_instance, _ORIGINAL_LOG_OUTCOME, _original_log_outcome)

        _original_process_job = worker_instance._process_job

        async def _process_job_patched(
            self: worker.Worker, context: job_context.JobContext
        ) -> None:
            carrier = context.job.task_kwargs.get(OTEL_CARRIER_KEY)
            link = _creation_link(carrier) if carrier else None
            links = [link] if link is not None else None
            context = context.evolve(job=_strip_carrier(context.job))

            attrs = _build_job_attributes(context, self.worker_id)
            metric_attrs: dict[str, Any] = {
                MESSAGING_DESTINATION_NAME: context.job.queue,
                MESSAGING_CLIENT_ID: str(self.worker_id or "unknown"),
                "procrastinate.task.name": context.job.task_name,
            }
            active_jobs.add(1, metric_attrs)
            start = time.monotonic()
            span = None
            try:
                with tracer.start_as_current_span(
                    f"process {context.job.queue}",
                    kind=SpanKind.CONSUMER,
                    attributes=attrs,
                    links=links,
                ) as span:
                    await _original_process_job(context)
            finally:
                duration = time.monotonic() - start
                active_jobs.add(-1, metric_attrs)
                outcome_attrs = {
                    **metric_attrs,
                    "procrastinate.job.outcome": _get_job_span_outcome_label(span),
                }
                job_duration.record(duration, outcome_attrs)
                jobs_total.add(1, outcome_attrs)

        worker_instance._process_job = types.MethodType(
            functools.wraps(_original_process_job)(_process_job_patched),
            worker_instance,
        )
        setattr(worker_instance, _ORIGINAL_PROCESS_JOB, _original_process_job)
        return worker_instance

    @staticmethod
    def uninstrument_worker(worker_instance: worker.Worker) -> worker.Worker:
        orig_log = getattr(worker_instance, _ORIGINAL_LOG_OUTCOME, None)
        if orig_log is not None:
            worker_instance._log_job_outcome = orig_log
            delattr(worker_instance, _ORIGINAL_LOG_OUTCOME)

        orig_process = getattr(worker_instance, _ORIGINAL_PROCESS_JOB, None)
        if orig_process is not None:
            worker_instance._process_job = orig_process
            delattr(worker_instance, _ORIGINAL_PROCESS_JOB)

        return worker_instance


def _run_defer_with_spans_sync(
    tracer: trace.Tracer,
    jobs_to_defer: list[jobs.Job],
    original: Any,
    connection: Any | None,
) -> list[jobs.Job]:
    if not jobs_to_defer:
        return original(jobs_to_defer, connection=connection)

    with (
        tracer.start_as_current_span(
            BATCH_SEND_SPAN_NAME,
            kind=SpanKind.PRODUCER,
            attributes=_build_batch_send_attributes(len(jobs_to_defer)),
        ),
        _DeferCreateSpans(tracer, jobs_to_defer) as create_spans,
    ):
        results = original(create_spans.jobs_with_ctx, connection=connection)
        create_spans.finalize(results)
        return results


async def _run_defer_with_spans_async(
    tracer: trace.Tracer,
    jobs_to_defer: list[jobs.Job],
    original: Any,
    connection: Any | None,
) -> list[jobs.Job]:
    if not jobs_to_defer:
        return await original(jobs_to_defer, connection=connection)

    with (
        tracer.start_as_current_span(
            BATCH_SEND_SPAN_NAME,
            kind=SpanKind.PRODUCER,
            attributes=_build_batch_send_attributes(len(jobs_to_defer)),
        ),
        _DeferCreateSpans(tracer, jobs_to_defer) as create_spans,
    ):
        results = await original(create_spans.jobs_with_ctx, connection=connection)
        create_spans.finalize(results)
        return results


class _DeferCreateSpans:
    def __init__(self, tracer: trace.Tracer, jobs_to_defer: list[jobs.Job]) -> None:
        self._tracer = tracer
        self._jobs_to_defer = jobs_to_defer
        self._create_spans: list[Span] = []
        self._finalized = False
        self.jobs_with_ctx: list[jobs.Job] = []

    def finalize(self, results: list[jobs.Job]) -> None:
        for create_span, result in zip(self._create_spans, results, strict=True):
            if create_span.is_recording():
                if result.id is not None:
                    create_span.set_attribute(MESSAGING_MESSAGE_ID, str(result.id))
                create_span.set_status(Status(StatusCode.OK))
            create_span.end()
        self._finalized = True

    def __enter__(self) -> Self:
        for job in self._jobs_to_defer:
            with self._tracer.start_as_current_span(
                f"{job.queue} create",
                kind=SpanKind.INTERNAL,
                attributes=_build_create_attributes(job),
                end_on_exit=False,
            ) as create_span:
                self.jobs_with_ctx.append(_job_with_carrier(job, _inject_carrier()))
                self._create_spans.append(create_span)
        return self

    def __exit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> Literal[False]:
        if not self._finalized:
            for create_span in self._create_spans:
                create_span.end()
        return False


def _build_job_attributes(
    context: job_context.JobContext,
    worker_id: int | None,
) -> dict[str, Any]:
    job = context.job
    attrs: dict[str, Any] = {
        MESSAGING_SYSTEM: "procrastinate",
        MESSAGING_OPERATION_TYPE: "process",
        MESSAGING_OPERATION_NAME: "process",
        MESSAGING_DESTINATION_NAME: job.queue,
        "procrastinate.task.name": job.task_name,
        "procrastinate.job.attempts": job.attempts,
        "procrastinate.job.priority": job.priority,
    }
    if job.id is not None:
        attrs[MESSAGING_MESSAGE_ID] = str(job.id)
    if worker_id is not None:
        attrs[MESSAGING_CLIENT_ID] = str(worker_id)
    if job.lock is not None:
        attrs["procrastinate.job.lock"] = job.lock
    if job.queueing_lock is not None:
        attrs["procrastinate.job.queueing_lock"] = job.queueing_lock
    if job.scheduled_at is not None:
        attrs["procrastinate.job.scheduled_at"] = job.scheduled_at.isoformat()
    if context.worker_name is not None:
        attrs["procrastinate.worker.name"] = context.worker_name

    return attrs


def _build_batch_send_attributes(message_count: int) -> dict[str, Any]:
    return {
        MESSAGING_SYSTEM: "procrastinate",
        MESSAGING_OPERATION_TYPE: "send",
        MESSAGING_BATCH_MESSAGE_COUNT: message_count,
    }


def _build_create_attributes(job: jobs.Job) -> dict[str, Any]:
    return {
        MESSAGING_SYSTEM: "procrastinate",
        MESSAGING_DESTINATION_NAME: job.queue,
        MESSAGING_OPERATION_NAME: job.task_name,
        MESSAGING_OPERATION_TYPE: "create",
    }


def _creation_link(carrier: dict[str, str] | Any) -> Link | None:
    if not isinstance(carrier, dict) or not carrier:
        return None
    ctx = propagate.extract(carrier)
    span_context = trace.get_current_span(ctx).get_span_context()
    if not span_context.is_valid:
        return None
    return Link(span_context)


def _strip_carrier(job: jobs.Job) -> jobs.Job:
    if OTEL_CARRIER_KEY not in job.task_kwargs:
        return job
    return job.evolve(
        task_kwargs={k: v for k, v in job.task_kwargs.items() if k != OTEL_CARRIER_KEY}
    )


def _job_with_carrier(job: jobs.Job, carrier: dict[str, str]) -> jobs.Job:
    return job.evolve(task_kwargs={**job.task_kwargs, OTEL_CARRIER_KEY: carrier})


def _inject_carrier() -> dict[str, str]:
    carrier: dict[str, str] = {}
    propagate.inject(carrier)
    return carrier


def _get_job_span_outcome_label(
    span: Span | None,
) -> Literal["error", "succeeded", "unknown"]:
    if not isinstance(span, ReadableSpan):
        return "unknown"

    match span.status.status_code:
        case StatusCode.ERROR:
            return "error"
        case StatusCode.OK:
            return "succeeded"
        case _:
            return "unknown"
