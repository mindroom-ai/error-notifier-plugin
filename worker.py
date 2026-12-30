"""Async worker for the MindRoom error notifier plugin."""

from __future__ import annotations

import asyncio
import json
import logging
import time
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Protocol

from .formatter import (
    format_alert,
    format_related_alert,
    format_thread_followup,
    raw_error_text,
    timestamp_for,
)
from .log_handler import ErrorLogHandler, installed_sending_var
from .models import ErrorFingerprint, NotifierSettings, ObservedError, ResolvedOpsRoom, non_empty_str
from .rate_limit import DecisionKind, RateLimiter
from .rules import action_for, matches
from .thread_store import CORRELATION_TTL_SECONDS, OpenThread, ThreadStore, await_completion

QUEUE_MAX_SIZE = 1000
THREAD_TAGS_EVENT_TYPE = "com.mindroom.thread.tags"
_SEND_RETRY_BACKOFF_SECONDS = 4.0
_THREAD_CORRELATION_TTL_SECONDS = 5.0
_WARNING_LOGGER = logging.getLogger("mindroom.plugins.error_notifier.worker")


class _MatrixAdmin(Protocol):
    async def resolve_alias(self, alias: str) -> str | None:
        """Resolve one Matrix room alias."""


class _SendContext(Protocol):
    event_name: str
    matrix_admin: _MatrixAdmin | None
    matrix_user_id: str

    async def send_message(
        self,
        room_id: str,
        text: str,
        *,
        thread_id: str | None = None,
    ) -> str | None:
        """Send one Matrix message."""


@dataclass(frozen=True, slots=True)
class WorkerDeps:
    """Worker dependencies that are injectable in tests."""

    clock: Callable[[], float] | None = None
    sleep: Callable[[float], Awaitable[None]] = asyncio.sleep


class ErrorNotifierWorker:
    """Drain observed errors, apply rules and rate limits, and send bundled thread alerts."""

    def __init__(
        self,
        ctx: _SendContext,
        settings: NotifierSettings,
        *,
        deps: WorkerDeps | None = None,
        previous_store: ThreadStore | None = None,
    ) -> None:
        self._ctx = ctx
        self._settings = settings
        self._deps = deps or WorkerDeps()
        self._clock = self._deps.clock or time.monotonic
        self._sending = installed_sending_var()
        self._queue: asyncio.Queue[ObservedError] = asyncio.Queue(maxsize=QUEUE_MAX_SIZE)
        self._rate_limiter: RateLimiter[ErrorFingerprint] = RateLimiter(settings.rate_limit_seconds, clock=self._clock)
        self._thread_store = ThreadStore.from_context(ctx, clock=self._clock, previous=previous_store)
        self._retry_tasks = _retry_tasks  # Keep this generation's loader-visible tasks for shutdown.
        self._task: asyncio.Task[None] | None = None
        self._loop: asyncio.AbstractEventLoop | None = None
        self._resolved_room: ResolvedOpsRoom | None = None
        self._resolution_attempted = False
        self._resolution_warning_emitted = False

    @property
    def task(self) -> asyncio.Task[None] | None:
        """Return the active worker task."""
        return self._task

    @property
    def queue(self) -> asyncio.Queue[ObservedError]:
        """Return the worker queue."""
        return self._queue

    def start(self) -> None:
        """Start the worker task once."""
        global _worker_task
        if self._task is not None and not self._task.done():
            return
        self._loop = asyncio.get_running_loop()
        self._task = asyncio.create_task(self._run(), name="error-notifier-worker")
        _worker_task = self._task

    def update_settings(self, settings: NotifierSettings) -> None:
        """Apply updated settings without replacing the queue."""
        room_changed = settings.ops_room != self._settings.ops_room
        self._settings = settings
        self._rate_limiter.configure_window(settings.rate_limit_seconds)
        if room_changed:
            self._resolved_room = None
            self._resolution_attempted = False
            self._resolution_warning_emitted = False
            self._rate_limiter = RateLimiter(settings.rate_limit_seconds, clock=self._clock)

    def submit(self, record: ObservedError) -> bool:
        """Queue one record without blocking, from any thread; MindRoom logs from more than one."""
        loop = self._loop
        if loop is not None and _running_loop() is not loop:
            try:
                loop.call_soon_threadsafe(self._put, record)
            except RuntimeError:  # The worker's loop closed.
                return False
            return True
        return self._put(record)

    def _put(self, record: ObservedError) -> bool:
        try:
            self._queue.put_nowait(record)
        except asyncio.QueueFull:
            _WARNING_LOGGER.warning(
                "error-notifier queue full; dropping newest error from %s event %s",
                record.logger,
                record.event,
            )
            return False
        return True

    def cancel(self) -> None:
        """Cancel the worker task and pending retries when running."""
        if self._task is not None and not self._task.done():
            self._task.cancel()
        for task in list(self._retry_tasks):
            task.cancel()

    async def wait_closed(self) -> None:
        """Wait for worker and retry tasks to finish, draining accepted saves even on cancellation."""
        worker = self._task
        try:
            if worker is not None:
                await asyncio.wait((worker,))
            retries = tuple(self._retry_tasks)
            if retries:
                await asyncio.wait(retries)
        except asyncio.CancelledError:
            self.cancel()
            tasks = [t for t in (self._task, *self._retry_tasks) if t is not None]
            await await_completion(asyncio.gather(*tasks, return_exceptions=True))
            raise
        finally:
            await self._thread_store.wait_persisted()
        for task in (worker, *retries):
            if task is not None and not task.cancelled():
                task.result()

    async def _run(self) -> None:
        last_sweep = self._clock()
        while True:
            try:
                record = await asyncio.wait_for(self._queue.get(), timeout=self._sweep_interval())
            except TimeoutError:
                await self._emit_sweep_summaries()
                last_sweep = self._clock()
                continue

            try:
                await self._handle_record(record)
                if self._clock() - last_sweep >= self._sweep_interval():
                    await self._emit_sweep_summaries()
                    last_sweep = self._clock()
            finally:
                self._queue.task_done()

    def _sweep_interval(self) -> float:
        return min(60.0, max(1.0, self._settings.rate_limit_seconds / 4))

    async def _handle_record(self, record: ObservedError) -> None:
        if not matches(record, self._settings):
            return

        room = await self._resolve_ops_room()
        if room is None:
            return

        fp = record.fingerprint
        corr_key, thread_key = _correlation_keys(record)
        lookup_key = corr_key if corr_key is not None else thread_key
        if lookup_key is not None and await self._try_send_related_cascade(room, record, fp, lookup_key):
            return

        decision = self._rate_limiter.gate(fp, record)
        if decision.kind is DecisionKind.SUPPRESS:
            if (existing := self._thread_store.get(room.room_id, fp)) is not None:
                self._record_correlations(room.room_id, record, existing.thread_id, fp)
            return

        existing = self._thread_store.get(room.room_id, fp)
        previous_thread: tuple[str, str] | None = None
        if existing is not None:
            resolved, _ = await self._resolved_at(room.room_id, existing.thread_id)
            if resolved:
                previous_thread = (room.room_id, existing.thread_id)
            else:
                is_rollup = decision.kind is DecisionKind.EMIT_RESUME
                count = decision.suppressed_count + 1 if is_rollup else 1
                self._record_correlations(room.room_id, record, existing.thread_id, fp)
                await self._send_followup(room, fp, existing, record, count=count, is_rollup=is_rollup)
                return

        recent_occurrences = decision.suppressed_count + 1 if decision.kind is DecisionKind.EMIT_RESUME else None
        self._rate_limiter.reset(fp)
        self._rate_limiter.gate(fp, record)
        await self._send_root_alert(
            room,
            record,
            fp,
            previous_thread=previous_thread,
            recent_occurrences=recent_occurrences,
        )

    def _record_correlations(self, room_id: str, record: ObservedError, thread_id: str, fp: ErrorFingerprint) -> None:
        corr_key, thread_key = _correlation_keys(record)
        if corr_key is not None:
            self._thread_store.record_correlation(room_id, corr_key, thread_id, fp, CORRELATION_TTL_SECONDS)
        if thread_key is not None:
            self._thread_store.record_correlation(room_id, thread_key, thread_id, fp, _THREAD_CORRELATION_TTL_SECONDS)

    async def _try_send_related_cascade(
        self, room: ResolvedOpsRoom, record: ObservedError, fp: ErrorFingerprint, lookup_key: str
    ) -> bool:
        entry = self._thread_store.lookup_correlation(room.room_id, lookup_key)
        if entry is None or entry.primary_fingerprint == fp:
            return False
        window = self._settings.rate_limit_seconds
        if self._thread_store.is_cascade_throttled(entry.thread_id, fp, window):
            return True
        resolved, _ = await self._resolved_at(room.room_id, entry.thread_id)
        if resolved:
            self._thread_store.forget_correlation(room.room_id, lookup_key)
            return False
        self._thread_store.record_cascade_emit(entry.thread_id, fp, window)
        await self._send_text(
            format_related_alert(record, action_for(record), include_stack_traces=self._settings.include_stack_traces),
            thread_id=entry.thread_id,
            room=room,
        )
        return True

    async def _send_root_alert(
        self,
        room: ResolvedOpsRoom,
        record: ObservedError,
        fp: ErrorFingerprint,
        *,
        previous_thread: tuple[str, str] | None = None,
        recent_occurrences: int | None = None,
    ) -> None:
        last_error, seen_at = raw_error_text(record), timestamp_for(record)
        replaced_id = previous_thread[1] if previous_thread is not None else None

        async def _on_delivered(event_id: str) -> None:
            current = self._thread_store.get(room.room_id, fp)
            self._record_correlations(room.room_id, record, event_id, fp)
            if current is None or (replaced_id is not None and current.thread_id == replaced_id):
                await self._thread_store.record(room.room_id, fp, event_id, last_error, seen_at)

        await self._send_text(
            format_alert(
                record,
                action_for(record),
                previous_thread=previous_thread,
                recent_occurrences=recent_occurrences,
                include_stack_traces=self._settings.include_stack_traces,
            ),
            room=room,
            on_delivered=_on_delivered,
        )

    async def _send_followup(
        self,
        room: ResolvedOpsRoom,
        fp: ErrorFingerprint,
        existing: OpenThread,
        record: ObservedError | None,
        *,
        count: int,
        is_rollup: bool,
    ) -> None:
        new_error = raw_error_text(record) if record is not None else None
        seen_at = timestamp_for(record)

        async def _on_delivered(_event_id: str) -> None:
            current = self._thread_store.get(room.room_id, fp)
            if current is not None and current.thread_id == existing.thread_id:
                updated_error = new_error if new_error is not None else current.last_error
                await self._thread_store.record(room.room_id, fp, existing.thread_id, updated_error, seen_at)

        await self._send_text(
            format_thread_followup(
                record,
                count=count,
                is_rollup=is_rollup,
                last_error=existing.last_error,
                include_stack_traces=self._settings.include_stack_traces,
            ),
            thread_id=existing.thread_id,
            room=room,
            on_delivered=_on_delivered,
        )

    async def _emit_sweep_summaries(self) -> None:
        entries = self._rate_limiter.sweep()
        if not entries or (room := await self._resolve_ops_room()) is None:
            return
        for entry in entries:
            existing = self._thread_store.get(room.room_id, entry.key)
            if existing is None:
                self._rate_limiter.reset(entry.key)
                if entry.last_record is not None:
                    self._rate_limiter.gate(entry.key, entry.last_record)
                    await self._send_root_alert(
                        room, entry.last_record, entry.key, recent_occurrences=entry.suppressed_count
                    )
                continue
            resolved, resolved_at = await self._resolved_at(room.room_id, existing.thread_id)
            if resolved:
                self._rate_limiter.reset(entry.key)
                record = entry.last_record
                record_dt = _parse_iso_datetime(record.timestamp) if record is not None else None
                if record is not None and (resolved_at is None or record_dt is None or record_dt > resolved_at):
                    self._rate_limiter.gate(entry.key, record)
                    await self._send_root_alert(
                        room,
                        record,
                        entry.key,
                        previous_thread=(room.room_id, existing.thread_id),
                        recent_occurrences=entry.suppressed_count,
                    )
                continue
            await self._send_followup(
                room, entry.key, existing, entry.last_record, count=entry.suppressed_count, is_rollup=True
            )

    async def _resolved_at(self, room_id: str, thread_id: str) -> tuple[bool, datetime | None]:
        query = getattr(self._ctx, "query_room_state", None)
        if not callable(query):
            return False, None
        state_key = json.dumps([thread_id, "resolved"], separators=(",", ":"))
        token = self._sending.set(True)
        try:
            result = await query(room_id, THREAD_TAGS_EVENT_TYPE, state_key)
        except Exception as exc:
            _WARNING_LOGGER.warning("error-notifier failed to query resolved state for thread %s: %s", thread_id, exc)
            return False, None
        finally:
            self._sending.reset(token)
        if not (isinstance(result, dict) and bool(result)):
            return False, None
        return True, _parse_iso_datetime(result.get("set_at"))

    async def _send_text(
        self,
        body: str,
        *,
        thread_id: str | None = None,
        room: ResolvedOpsRoom | None = None,
        on_delivered: Callable[[str], Awaitable[None]] | None = None,
    ) -> str | None:
        target = room if room is not None else await self._resolve_ops_room()
        if target is None:
            return None
        handled, event_id = await self._attempt_send(target, body, thread_id)
        if event_id is not None and on_delivered is not None:
            await on_delivered(event_id)
        if not handled:
            task = asyncio.create_task(
                self._retry_send(target, body, thread_id, on_delivered),
                name="error-notifier-retry",
            )
            self._retry_tasks.add(task)
            task.add_done_callback(self._retry_tasks.discard)
        return event_id

    async def _retry_send(
        self,
        room: ResolvedOpsRoom,
        body: str,
        thread_id: str | None,
        on_delivered: Callable[[str], Awaitable[None]] | None,
    ) -> None:
        await self._deps.sleep(_SEND_RETRY_BACKOFF_SECONDS)
        handled, event_id = await self._attempt_send(room, body, thread_id)
        if event_id is not None and on_delivered is not None:
            await on_delivered(event_id)
        if not handled:
            _WARNING_LOGGER.warning("error-notifier send returned no event id for room %s", room.room_id)

    async def _attempt_send(self, room: ResolvedOpsRoom, body: str, thread_id: str | None) -> tuple[bool, str | None]:
        """Send one message; return `(handled, event_id)` where `handled=False` requests a retry."""
        try:
            token = self._sending.set(True)
            try:
                event_id = await self._ctx.send_message(room_id=room.room_id, text=body, thread_id=thread_id)
            finally:
                self._sending.reset(token)
        except Exception as exc:
            _WARNING_LOGGER.warning("error-notifier failed to send alert", exc_info=(type(exc), exc, exc.__traceback__))
            return True, None
        return event_id is not None, event_id

    async def _resolve_ops_room(self) -> ResolvedOpsRoom | None:
        if self._resolved_room is not None:
            return self._resolved_room
        if self._resolution_attempted:
            return None

        self._resolution_attempted = True
        try:
            resolved = await resolve_ops_room(self._ctx, self._settings)
        except Exception:
            # Only a completed lookup can be cached; the next matching record can resolve again.
            self._resolution_attempted = False
            if not self._resolution_warning_emitted:
                _WARNING_LOGGER.warning("error-notifier failed to look up ops room alias")
                self._resolution_warning_emitted = True
            return None
        if resolved is None:
            if not self._resolution_warning_emitted:
                _WARNING_LOGGER.warning("error-notifier ops room could not be resolved: %s", self._settings.ops_room)
                self._resolution_warning_emitted = True
            return None
        self._resolved_room = resolved
        return resolved


def _correlation_keys(record: ObservedError) -> tuple[str | None, str | None]:
    corr_id = non_empty_str(record.event_dict.get("correlation_id"))
    corr_key = f"corr:{corr_id}" if corr_id is not None else None
    src_room_id = non_empty_str(record.event_dict.get("room_id"))
    src_thread_id = non_empty_str(record.event_dict.get("thread_id"))
    thread_key = f"thread:{src_room_id}:{src_thread_id}" if src_room_id and src_thread_id else None
    return corr_key, thread_key


def _parse_iso_datetime(value: object) -> datetime | None:
    text = non_empty_str(value)
    if text is None:
        return None
    try:
        parsed = datetime.fromisoformat(text)
    except ValueError:
        return None
    return (parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed).astimezone(UTC)


def _running_loop() -> asyncio.AbstractEventLoop | None:
    try:
        return asyncio.get_running_loop()
    except RuntimeError:
        return None


_worker: ErrorNotifierWorker | None = None
_worker_task: asyncio.Task[None] | None = None
_retry_tasks: set[asyncio.Task[None]] = set()


def start_worker(
    ctx: _SendContext,
    settings: NotifierSettings,
    *,
    deps: WorkerDeps | None = None,
    handler: ErrorLogHandler | None = None,
) -> ErrorNotifierWorker:
    """Start or reconfigure the module-global worker."""
    global _worker
    if _worker is None:
        previous = handler.worker if handler is not None else None
        previous_store = previous._thread_store if previous is not None and previous._ctx is ctx else None
        _worker = ErrorNotifierWorker(ctx, settings, deps=deps, previous_store=previous_store)
    else:
        _worker.update_settings(settings)
    _worker.start()
    if handler is not None:
        handler.worker = _worker
    return _worker


def enqueue_record(record: ObservedError) -> bool:
    """Queue one record on the running worker."""
    return False if _worker is None else _worker.submit(record)


def current_worker() -> ErrorNotifierWorker | None:
    """Return the module-global worker for tests."""
    return _worker


def cancel_worker() -> None:
    """Cancel the module-global worker and forget it."""
    global _worker, _worker_task
    if _worker is not None:
        _worker.cancel()
    _worker = None
    _worker_task = None


async def resolve_ops_room(ctx: _SendContext, settings: NotifierSettings) -> ResolvedOpsRoom | None:
    """Resolve the configured ops room without creating rooms."""
    ops_room = settings.ops_room.strip()
    if not ops_room:
        return None
    if ops_room.startswith("!"):
        return ResolvedOpsRoom(room_id=ops_room, label=ops_room)

    admin = ctx.matrix_admin
    if admin is None:
        return None

    alias = ops_room if ops_room.startswith("#") else _alias_from_localpart(ctx, ops_room)
    if alias is None:
        return None
    room_id = await admin.resolve_alias(alias)
    return None if room_id is None else ResolvedOpsRoom(room_id=room_id, label=alias)


def _alias_from_localpart(ctx: _SendContext, localpart: str) -> str | None:
    # Only the first colon separates the localpart; the server name can contain colons.
    _, _, server_name = ctx.matrix_user_id.partition(":")
    return f"#{localpart}:{server_name}" if server_name else None
