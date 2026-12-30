# ruff: noqa: D103
"""Tests for the error-notifier async worker."""

from __future__ import annotations

import asyncio
import logging
import threading

import pytest
from conftest import FakeHookContext, FakeMatrixAdmin, remove_installed_handlers
from error_notifier_test_import import worker as worker_module
from error_notifier_test_import.log_handler import install_error_log_handler
from error_notifier_test_import.models import NotifierSettings, ObservedError
from error_notifier_test_import.worker import (
    _SEND_RETRY_BACKOFF_SECONDS,
    ErrorNotifierWorker,
    WorkerDeps,
    resolve_ops_room,
)


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _record(**overrides: object) -> ObservedError:
    values = {
        "logger": "mindroom.orchestrator",
        "level": "error",
        "event": "test_burst_error",
        "timestamp": "2026-05-20T21:29:40+00:00",
        "event_dict": {"error": "boom"},
        "exception": None,
    }
    values.update(overrides)
    return ObservedError(**values)


def _ctx(*, room_id: str | None = "!ops:localhost") -> FakeHookContext:
    return FakeHookContext(
        matrix_admin=FakeMatrixAdmin({"#ops:localhost": room_id}),
    )


@pytest.mark.asyncio
async def test_queue_draining_delivers_single_event() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))

    await worker._handle_record(_record())

    assert len(ctx.sent) == 1
    assert ctx.sent[0]["room_id"] == "!ops:localhost"
    assert r"🚨 `mindroom.orchestrator`: test\_burst\_error" in ctx.sent[0]["text"]
    assert ctx.sent[0]["thread_id"] is None


@pytest.mark.asyncio
async def test_worker_inlines_stack_trace_when_enabled() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(extra_events=("test_burst_error",), include_stack_traces=True),
    )

    await worker._handle_record(_record(exception="Traceback\nRuntimeError: boom"))

    assert len(ctx.sent) == 1
    assert "<details><summary>Stack trace</summary>" in ctx.sent[0]["text"]
    assert "RuntimeError: boom" in ctx.sent[0]["text"]


@pytest.mark.asyncio
async def test_submit_from_another_thread_queues_on_the_worker_loop() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))
    put_threads: list[int] = []
    put_nowait = worker.queue.put_nowait

    def recording_put_nowait(record: ObservedError) -> None:
        put_threads.append(threading.get_ident())
        put_nowait(record)

    worker.queue.put_nowait = recording_put_nowait  # type: ignore[method-assign]
    worker.start()

    submitted = await asyncio.to_thread(worker.submit, _record())
    for _ in range(100):
        if ctx.sent:
            break
        await asyncio.sleep(0.01)
    worker.cancel()
    await worker.wait_closed()

    assert submitted
    assert put_threads == [threading.get_ident()]
    assert len(ctx.sent) == 1


@pytest.mark.asyncio
async def test_actual_run_loop_drains_submitted_record() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))
    worker.start()
    assert worker.submit(_record())

    await asyncio.wait_for(worker.queue.join(), timeout=1)
    worker.cancel()
    await worker.wait_closed()

    assert len(ctx.sent) == 1


@pytest.mark.asyncio
async def test_periodic_sweep_emits_suppression_after_quiet_window() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=5, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )
    await worker._handle_record(_record())
    await worker._handle_record(_record())
    clock.now = 5

    await worker._emit_sweep_summaries()

    assert len(ctx.sent) == 2
    assert ctx.sent[1]["thread_id"] == "$event-1"
    assert "🔁 +1 occurrence (latest:" in ctx.sent[1]["text"]


@pytest.mark.asyncio
async def test_fresh_event_after_suppression_emits_summary_then_alert() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=5, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )
    await worker._handle_record(_record())
    await worker._handle_record(_record())
    clock.now = 5

    await worker._handle_record(_record())

    assert len(ctx.sent) == 2
    assert ctx.sent[1]["thread_id"] == "$event-1"
    assert "🔁 +2 occurrences (latest:" in ctx.sent[1]["text"]


@pytest.mark.asyncio
async def test_non_matching_record_is_ignored() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))

    await worker._handle_record(_record(level="info"))

    assert ctx.sent == []


@pytest.mark.asyncio
async def test_sender_returns_none_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    ctx = _ctx()
    ctx.send_result = None
    sleeps: list[float] = []

    async def _sleep(seconds: float) -> None:
        sleeps.append(seconds)

    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(extra_events=("test_burst_error",)),
        deps=WorkerDeps(sleep=_sleep),
    )

    await worker._handle_record(_record())
    await worker.wait_closed()

    assert sleeps == [_SEND_RETRY_BACKOFF_SECONDS]
    assert len(ctx.sent) == 2
    assert "send returned no event id" in caplog.text


@pytest.mark.asyncio
async def test_sender_returns_none_retries_once_without_blocking_other_alerts(
    caplog: pytest.LogCaptureFixture,
) -> None:
    retry_sleeping = asyncio.Event()
    release_retry = asyncio.Event()
    ctx = _ctx()
    ctx.send_result = None

    async def _sleep(seconds: float) -> None:
        assert seconds == _SEND_RETRY_BACKOFF_SECONDS
        retry_sleeping.set()
        await release_retry.wait()

    async def _recover_after_first(_room_id: str) -> None:
        if ctx.sent:
            ctx.send_result = "$event"

    ctx.on_send = _recover_after_first
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(extra_events=("first_blip", "second_alert")),
        deps=WorkerDeps(sleep=_sleep),
    )
    worker.start()
    try:
        worker.submit(_record(event="first_blip"))
        await asyncio.wait_for(retry_sleeping.wait(), timeout=1)
        assert len(ctx.sent) == 1

        worker.submit(_record(event="second_alert"))
        await asyncio.wait_for(worker.queue.join(), timeout=1)
        assert len(ctx.sent) == 2
        assert "second_alert" in ctx.sent[1]["text"]

        release_retry.set()
        await asyncio.wait_for(asyncio.gather(*list(worker_module._retry_tasks)), timeout=1)
        assert len(ctx.sent) == 3
        assert "first_blip" in ctx.sent[2]["text"]
        assert "send returned no event id" not in caplog.text
    finally:
        release_retry.set()
        worker.cancel()
        await worker.wait_closed()


@pytest.mark.asyncio
async def test_sender_raises_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    ctx = _ctx()
    ctx.send_raises = RuntimeError("send failed")
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))

    await worker._handle_record(_record())

    assert "failed to send alert" in caplog.text


@pytest.mark.asyncio
async def test_unresolved_ops_room_warns_once_and_noops(caplog: pytest.LogCaptureFixture) -> None:
    ctx = _ctx(room_id=None)
    assert ctx.matrix_admin is not None
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))

    await worker._handle_record(_record())
    await worker._handle_record(_record(event="second_event"))

    assert ctx.matrix_admin.calls == ["#ops:localhost"]
    assert ctx.sent == []
    assert caplog.text.count("ops room could not be resolved") == 1


@pytest.mark.asyncio
async def test_alias_lookup_error_does_not_stop_queue_drain(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    alias = "#ops:localhost:8448"
    admin = FakeMatrixAdmin({alias: "!ops:localhost:8448"})
    ctx = FakeHookContext(matrix_admin=admin, matrix_user_id="@router:localhost:8448")
    resolve_alias = admin.resolve_alias

    async def _temporary_failure(alias: str) -> str | None:
        room_id = await resolve_alias(alias)
        if len(admin.calls) <= 2:
            raise TimeoutError("invented lookup exception detail")
        return room_id

    monkeypatch.setattr(admin, "resolve_alias", _temporary_failure)
    worker = ErrorNotifierWorker(ctx, NotifierSettings())
    worker.start()
    task = worker.task
    try:
        for attempts in (1, 2):
            assert worker.submit(_record(event="undelivered"))
            await asyncio.wait_for(worker.queue.join(), timeout=1)
            assert task is not None and not task.done()
            assert admin.calls == [alias] * attempts
            assert ctx.sent == []

        assert worker.submit(_record(event="delivered"))
        assert worker.submit(_record(event="cached"))
        await asyncio.wait_for(worker.queue.join(), timeout=1)

        assert admin.calls == [alias] * 3
        assert [item["room_id"] for item in ctx.sent] == ["!ops:localhost:8448"] * 2
        assert "delivered" in ctx.sent[0]["text"] and "undelivered" not in ctx.sent[0]["text"]
        assert "cached" in ctx.sent[1]["text"]
        warnings = [record for record in caplog.records if record.name == "mindroom.plugins.error_notifier.worker"]
        (warning,) = warnings
        assert warning.levelno == logging.WARNING
        assert warning.getMessage() == "error-notifier failed to look up ops room alias"
        assert warning.exc_info is None
    finally:
        worker.cancel()
        await asyncio.wait_for(worker.wait_closed(), timeout=1)


@pytest.mark.asyncio
async def test_cancel_while_resolving_alias(monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture) -> None:
    started = asyncio.Event()
    admin = FakeMatrixAdmin()

    async def _pause_lookup(_alias: str) -> str | None:
        started.set()
        await asyncio.Event().wait()
        return None

    monkeypatch.setattr(admin, "resolve_alias", _pause_lookup)
    ctx = FakeHookContext(matrix_admin=admin)
    worker = ErrorNotifierWorker(ctx, NotifierSettings())
    worker.start()
    try:
        assert worker.submit(_record())
        await asyncio.wait_for(started.wait(), timeout=1)
    finally:
        worker.cancel()
        await asyncio.wait_for(worker.wait_closed(), timeout=1)

    await asyncio.wait_for(worker.queue.join(), timeout=1)
    assert worker.task is not None and worker.task.cancelled()
    assert ctx.sent == []
    assert not caplog.records


def test_submit_queue_full_logs_warning(caplog: pytest.LogCaptureFixture) -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))
    worker.queue.put_nowait(_record())
    worker.queue._maxsize = 1

    assert not worker.submit(_record())
    assert "queue full" in caplog.text


@pytest.mark.asyncio
async def test_full_room_id_passes_through_resolver() -> None:
    ctx = FakeHookContext(matrix_admin=None)
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(ops_room="!abc:server", extra_events=("test_burst_error",)),
    )

    await worker._handle_record(_record())

    assert ctx.sent[0]["room_id"] == "!abc:server"


@pytest.mark.asyncio
async def test_start_is_idempotent() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))
    worker.start()
    first_task = worker.task
    worker.start()

    assert worker.task is first_task
    worker.cancel()
    await worker.wait_closed()


@pytest.mark.asyncio
async def test_reconfigure_updates_rate_limit_without_losing_queue() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=300, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )
    await worker._handle_record(_record())
    await worker._handle_record(_record())
    worker.update_settings(NotifierSettings(rate_limit_seconds=5, extra_events=("test_burst_error",)))
    clock.now = 5

    await worker._emit_sweep_summaries()

    assert ctx.sent[1]["thread_id"] == "$event-1"
    assert "🔁 +1 occurrence (latest:" in ctx.sent[1]["text"]


@pytest.mark.asyncio
async def test_reconfigure_changed_room_resolves_again() -> None:
    clock = Clock()
    ctx = FakeHookContext(matrix_admin=FakeMatrixAdmin({"#ops:localhost": "!ops", "#dev:localhost": "!dev"}))
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=5, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )
    await worker._handle_record(_record())
    await worker._handle_record(_record())  # suppressed in !ops

    worker.update_settings(NotifierSettings(ops_room="dev", rate_limit_seconds=5, extra_events=("test_burst_error",)))
    clock.now = 5
    await worker._emit_sweep_summaries()  # old !ops bucket cleared, must not cross into !dev
    await worker._handle_record(_record(event="agent_start_failed"))

    assert [item["room_id"] for item in ctx.sent] == ["!ops", "!dev"]


@pytest.mark.asyncio
async def test_task_cancel_shuts_down_cleanly() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error",)))
    worker.start()
    worker.cancel()

    await asyncio.wait_for(worker.wait_closed(), timeout=1)


@pytest.mark.asyncio
async def test_wait_closed_without_task_is_noop() -> None:
    worker = ErrorNotifierWorker(_ctx(), NotifierSettings())

    await worker.wait_closed()


@pytest.mark.asyncio
@pytest.mark.parametrize("server_name", ["localhost:8448", "[::1]:8448"])
async def test_resolve_ops_room_preserves_server_name(server_name: str) -> None:
    alias = f"#ops:{server_name}"
    admin = FakeMatrixAdmin({alias: "!ops"})
    ctx = FakeHookContext(matrix_admin=admin, matrix_user_id=f"@router:{server_name}")

    resolved = await resolve_ops_room(ctx, NotifierSettings(ops_room="ops"))

    assert admin.calls == [alias]
    assert resolved is not None
    assert resolved.room_id == "!ops"
    assert resolved.label == alias


@pytest.mark.asyncio
async def test_resolve_ops_room_failure_modes_and_aliases() -> None:
    assert await resolve_ops_room(_ctx(), NotifierSettings(ops_room="")) is None
    assert await resolve_ops_room(FakeHookContext(matrix_admin=None), NotifierSettings()) is None
    alias = "#ops:remote.example:8448"
    admin = FakeMatrixAdmin({alias: "!ops"})
    for matrix_user_id in ("@bad", "@bad:"):
        bad_user = FakeHookContext(matrix_admin=admin, matrix_user_id=matrix_user_id)
        assert await resolve_ops_room(bad_user, NotifierSettings()) is None
    assert admin.calls == []

    resolved = await resolve_ops_room(FakeHookContext(matrix_admin=admin), NotifierSettings(ops_room=alias))

    assert admin.calls == [alias]
    assert resolved is not None
    assert resolved.room_id == "!ops"
    assert resolved.label == alias


@pytest.mark.asyncio
async def test_global_worker_lifecycle_functions() -> None:
    worker_module.cancel_worker()
    assert not worker_module.enqueue_record(_record())
    assert worker_module.current_worker() is None

    ctx = _ctx()
    worker = worker_module.start_worker(ctx, NotifierSettings(extra_events=("test_burst_error",)))
    same_worker = worker_module.start_worker(ctx, NotifierSettings(rate_limit_seconds=5))

    assert same_worker is worker
    assert worker_module.current_worker() is worker
    worker_module.cancel_worker()
    assert worker_module.current_worker() is None
    await worker.wait_closed()


@pytest.mark.asyncio
async def test_errors_logged_during_send_are_dropped() -> None:
    async def _log_send_failure(room_id: str) -> None:
        logging.getLogger("mindroom.matrix.client_delivery").error(
            {
                "event": "matrix_message_send_failed",
                "room_id": room_id,
                "error": "502 Bad Gateway",
                "cache_bypass": False,
            },
        )
        logging.getLogger("mindroom.bot").error(
            {"event": "Failed to send hook message", "room_id": room_id, "source_hook": "error-notifier:bot:ready"},
        )

    ctx = FakeHookContext(
        matrix_admin=FakeMatrixAdmin({"#ops:localhost": "!ops:localhost"}),
        send_result=None,
        on_send=_log_send_failure,
    )
    received: list[ObservedError] = []
    worker = ErrorNotifierWorker(ctx, NotifierSettings())

    def _on_error(record: ObservedError) -> None:
        received.append(record)
        worker.submit(record)

    install_error_log_handler(_on_error)
    worker.start()
    try:
        logging.getLogger("mindroom.orchestrator").error({"event": "config_update_failed", "error": "boom"})
        await asyncio.wait_for(worker.queue.join(), timeout=1)

        assert [record.event for record in received] == ["config_update_failed"]
        assert len(ctx.sent) == 1

        # Probe in the SAME task that runs a raising _send_text to verify finally resets the ContextVar.
        ctx.send_raises = RuntimeError("502")
        await worker._send_text("probe")
        ctx.send_raises = None
        ctx.send_result = "$event"

        logging.getLogger("mindroom.matrix.client_delivery").error(
            {
                "event": "matrix_message_send_failed",
                "room_id": "!other:localhost",
                "error": "502 Bad Gateway",
                "cache_bypass": False,
            },
        )
        await asyncio.wait_for(worker.queue.join(), timeout=1)

        assert [record.event for record in received] == ["config_update_failed", "matrix_message_send_failed"]
        assert len(ctx.sent) == 2
        assert "matrix_message_send_failed" in ctx.sent[1]["text"]
    finally:
        worker.cancel()
        await worker.wait_closed()
        remove_installed_handlers()


@pytest.mark.asyncio
async def test_concurrent_task_error_during_send_is_still_received() -> None:
    send_started = asyncio.Event()
    release_send = asyncio.Event()

    async def _pause_first_send(_room_id: str) -> None:
        if not send_started.is_set():
            send_started.set()
            await release_send.wait()

    ctx = FakeHookContext(
        matrix_admin=FakeMatrixAdmin({"#ops:localhost": "!ops:localhost"}),
        on_send=_pause_first_send,
    )
    received: list[ObservedError] = []
    worker = ErrorNotifierWorker(ctx, NotifierSettings())

    def _on_error(record: ObservedError) -> None:
        received.append(record)
        worker.submit(record)

    install_error_log_handler(_on_error)
    worker.start()
    try:
        logging.getLogger("mindroom.orchestrator").error({"event": "config_update_failed"})
        await asyncio.wait_for(send_started.wait(), timeout=1)

        # Another task's send failure while the notifier is awaiting its own send must still be captured.
        logging.getLogger("mindroom.matrix.client_delivery").error(
            {"event": "matrix_message_send_failed", "room_id": "!agent:localhost", "error": "502"},
        )
        release_send.set()
        await asyncio.wait_for(worker.queue.join(), timeout=1)

        assert [record.event for record in received] == ["config_update_failed", "matrix_message_send_failed"]
        assert len(ctx.sent) == 2
    finally:
        release_send.set()
        worker.cancel()
        await worker.wait_closed()
        remove_installed_handlers()


@pytest.mark.asyncio
async def test_errors_logged_during_retry_send_are_dropped() -> None:
    send_calls = 0

    async def _log_every_send(room_id: str) -> None:
        nonlocal send_calls
        send_calls += 1
        logging.getLogger("mindroom.matrix.client_delivery").error(
            {"event": "matrix_message_send_failed", "room_id": room_id, "error": "502 Bad Gateway"},
        )

    async def _no_sleep(_seconds: float) -> None:
        return None

    ctx = FakeHookContext(
        matrix_admin=FakeMatrixAdmin({"#ops:localhost": "!ops:localhost"}),
        send_result=None,
        on_send=_log_every_send,
    )
    received: list[ObservedError] = []
    worker = ErrorNotifierWorker(ctx, NotifierSettings(), deps=WorkerDeps(sleep=_no_sleep))

    def _on_error(record: ObservedError) -> None:
        received.append(record)
        worker.submit(record)

    install_error_log_handler(_on_error)
    worker.start()
    try:
        logging.getLogger("mindroom.orchestrator").error({"event": "config_update_failed", "error": "boom"})
        await asyncio.wait_for(worker.queue.join(), timeout=1)
        await asyncio.wait_for(asyncio.gather(*list(worker_module._retry_tasks)), timeout=1)

        assert send_calls == 2
        assert len(ctx.sent) == 2
        assert [record.event for record in received] == ["config_update_failed"]
    finally:
        worker.cancel()
        await worker.wait_closed()
        remove_installed_handlers()
