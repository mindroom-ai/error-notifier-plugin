# ruff: noqa: D103
"""End-to-end tests for error-notifier thread bundling, resolution, recovery, and cascades."""

from __future__ import annotations

import asyncio
import json
import logging
import os
from collections.abc import Callable
from concurrent.futures import Executor
from functools import partial
from pathlib import Path
from types import SimpleNamespace

import pytest
from conftest import FakeHookContext, FakeMatrixAdmin, remove_installed_handlers, stall_next_fsync
from error_notifier_test_import import worker as worker_module
from error_notifier_test_import.log_handler import install_error_log_handler
from error_notifier_test_import.models import NotifierSettings, ObservedError
from error_notifier_test_import.thread_store import ThreadStore
from error_notifier_test_import.worker import ErrorNotifierWorker, WorkerDeps


class Clock:
    def __init__(self) -> None:
        self.now = 0.0

    def __call__(self) -> float:
        return self.now


def _record(**overrides: object) -> ObservedError:
    values: dict[str, object] = {
        "logger": "mindroom.orchestrator",
        "level": "error",
        "event": "test_burst_error",
        "timestamp": "2026-05-20T21:29:40+00:00",
        "event_dict": {"error": "boom"},
        "exception": None,
    }
    values.update(overrides)
    return ObservedError(**values)  # type: ignore[arg-type]


def _ctx(*, room_id: str | None = "!ops:localhost", state_root: Path | None = None) -> FakeHookContext:
    return FakeHookContext(
        matrix_admin=FakeMatrixAdmin({"#ops:localhost": room_id}),
        state_root=state_root,
    )


@pytest.mark.asyncio
async def test_open_thread_persists_across_restart_and_deduplicates_error(tmp_path: Path) -> None:
    clock = Clock()
    ctx = _ctx(state_root=tmp_path)
    settings = NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",))
    worker1 = ErrorNotifierWorker(ctx, settings, deps=WorkerDeps(clock=clock))

    await worker1._handle_record(_record(event_dict={"error": "502 Bad Gateway"}))
    assert (tmp_path / "open_threads.json").exists()
    assert ctx.sent[0]["thread_id"] is None

    # Same error inside window -> suppressed; sweep sends compact 1-line rollup without repeating error:.
    await worker1._handle_record(_record(event_dict={"error": "502 Bad Gateway"}))
    clock.now = 10
    await worker1._emit_sweep_summaries()
    assert ctx.sent[1]["thread_id"] == "$event-1"
    assert ctx.sent[1]["text"] == "🔁 +1 occurrence (latest: 2026-05-20T21:29:40+00:00)"

    # Restart worker from same state_root; error recurs with changed message -> replies in same thread with error:.
    worker2 = ErrorNotifierWorker(ctx, settings, deps=WorkerDeps(clock=clock))
    await worker2._handle_record(
        _record(timestamp="2026-05-20T22:00:00+00:00", event_dict={"error": "503 Service Unavailable"})
    )
    assert len(ctx.sent) == 3
    assert ctx.sent[2]["thread_id"] == "$event-1"
    assert ctx.sent[2]["text"] == "🔁 Recurred — 2026-05-20T22:00:00+00:00\nerror:   503 Service Unavailable"


@pytest.mark.asyncio
async def test_followup_fsync_does_not_block_an_unrelated_task(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    clock = Clock()
    ctx = _ctx(state_root=tmp_path)
    worker = ErrorNotifierWorker(
        ctx, NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)), deps=WorkerDeps(clock=clock)
    )
    await worker._handle_record(_record())
    clock.now = 10
    updated = _record(event_dict={"error": "updated"})
    with stall_next_fsync(monkeypatch) as (started, release):

        async def _unrelated() -> None:
            await started.wait()
            assert not release.is_set(), "fsync safety timeout expired before the unrelated task could run"
            assert not followup.done()
            release.set()

        followup = asyncio.create_task(worker._handle_record(updated))
        probe = asyncio.create_task(_unrelated())
        try:
            await asyncio.wait_for(probe, timeout=4)
        finally:
            release.set()
            await asyncio.wait_for(followup, timeout=2)

    assert ctx.sent[-1]["thread_id"] == "$event-1"


@pytest.mark.asyncio
async def test_shutdown_drains_ordered_retry_and_worker_saves(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    retry_ready, release_retry, normal_sent = asyncio.Event(), asyncio.Event(), asyncio.Event()
    ctx = _ctx(state_root=tmp_path)
    ctx.send_result = None
    room = "!ops:localhost"
    retry_record, normal_record = _record(event="retry_probe"), _record(event="normal_probe")
    retry_key, normal_key = retry_record.fingerprint.canonical(), normal_record.fingerprint.canonical()
    path = tmp_path / "open_threads.json"
    writes: list[dict[str, str]] = []
    original_replace = os.replace

    def _replace(source: str, destination: Path) -> None:
        original_replace(source, destination)
        entries = json.loads(path.read_text(encoding="utf-8"))[room]
        writes.append({key: entry["thread_id"] for key, entry in entries.items()})

    async def _sleep(_seconds: float) -> None:
        retry_ready.set()
        await release_retry.wait()

    async def _send(_room: str) -> None:
        if len(ctx.sent) == 2:
            normal_sent.set()

    ctx.on_send = _send
    worker = ErrorNotifierWorker(
        ctx, NotifierSettings(extra_events=("retry_probe", "normal_probe")), deps=WorkerDeps(sleep=_sleep)
    )
    monkeypatch.setattr(os, "replace", _replace)
    worker.start()
    try:
        worker.submit(retry_record)
        await asyncio.wait_for(retry_ready.wait(), timeout=2)
        assert not path.exists()  # Initial send returned no event id.
        with stall_next_fsync(monkeypatch) as (started, release):
            ctx.send_result = "$event"
            release_retry.set()
            await asyncio.wait_for(started.wait(), timeout=2)
            worker.submit(normal_record)
            await asyncio.wait_for(normal_sent.wait(), timeout=2)
            assert not path.exists()

            worker.cancel()
            closing = asyncio.create_task(worker.wait_closed())
            await asyncio.sleep(0)
            closing.cancel()
            await asyncio.sleep(0)
            assert not closing.done()
            closing.cancel()
            release.set()
            with pytest.raises(asyncio.CancelledError):
                await asyncio.wait_for(closing, timeout=2)

        assert writes == [{retry_key: "$event-2"}, {retry_key: "$event-2", normal_key: "$event-3"}]
    finally:
        worker.cancel()
        await worker.wait_closed()


@pytest.mark.asyncio
async def test_save_failure_keeps_old_file_and_recovers_without_redelivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    ctx = _ctx(state_root=tmp_path)
    worker = ErrorNotifierWorker(ctx, NotifierSettings(extra_events=("test_burst_error", "other_probe")))
    await worker._handle_record(_record())
    path = tmp_path / "open_threads.json"
    previous = path.read_bytes()
    other = _record(event="other_probe")

    def _fail_replace(_source: str, _destination: Path) -> None:
        raise OSError("synthetic disk failure")

    with monkeypatch.context() as patch:
        patch.setattr(os, "replace", _fail_replace)
        await worker._handle_record(other)
    assert (
        "mindroom.plugins.error_notifier.worker",
        logging.WARNING,
        "error-notifier failed to persist open threads: synthetic disk failure",
    ) in caplog.record_tuples
    assert path.read_bytes() == previous
    assert os.listdir(tmp_path) == [path.name]
    assert len(ctx.sent) == 2 and not worker_module._retry_tasks

    latest = _record(event="test_burst_error", logger="mindroom.ai")
    await worker._handle_record(latest)
    recovered = ThreadStore(tmp_path).get("!ops:localhost", other.fingerprint)
    assert recovered is not None and recovered.thread_id == "$event-2"
    assert len(ctx.sent) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", [False, True], ids=["consumer", "retry"])
async def test_executor_rejection_after_delivery(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture, *, retry: bool
) -> None:
    ctx = _ctx(state_root=tmp_path)
    ctx.send_result = None if retry else "$event"
    first, second = _record(), _record(event="later_probe")
    path = tmp_path / "open_threads.json"
    release_retry = asyncio.Event()

    async def _sleep(_seconds: float) -> None:
        await release_retry.wait()

    loop = asyncio.get_running_loop()
    run_in_executor = loop.run_in_executor
    rejected: list[Callable[[], None]] = []

    def _submit(executor: Executor | None, call: Callable[..., None], *args: object) -> asyncio.Future[None]:
        if not rejected:
            rejected.append(partial(call, *args))
            msg = "synthetic executor rejection"
            raise RuntimeError(msg)
        return run_in_executor(executor, call, *args)

    monkeypatch.setattr(loop, "run_in_executor", _submit)
    worker = ErrorNotifierWorker(
        ctx, NotifierSettings(extra_events=(first.event, second.event)), deps=WorkerDeps(sleep=_sleep)
    )
    worker.start()
    try:
        worker.submit(first)
        await asyncio.wait_for(worker.queue.join(), timeout=2)
        if retry:
            (retry_task,) = worker_module._retry_tasks
            ctx.send_result = "$event"
            release_retry.set()
            await asyncio.wait_for(retry_task, timeout=2)
        assert worker.task is not None and not worker.task.done()
        assert not path.exists()
        assert (
            "mindroom.plugins.error_notifier.worker",
            logging.WARNING,
            "error-notifier failed to persist open threads: executor submission rejected",
        ) in caplog.record_tuples
        worker.submit(second)
        await asyncio.wait_for(worker.queue.join(), timeout=2)
        assert not worker_module._retry_tasks
    finally:
        worker.cancel()
        await worker.wait_closed()

    first_delivery = 2 if retry else 1
    assert len(ctx.sent) == first_delivery + 1
    store = ThreadStore(tmp_path)
    for deliveries, record in enumerate((first, second), start=first_delivery):
        entry = store.get("!ops:localhost", record.fingerprint)
        assert entry is not None and entry.thread_id == f"$event-{deliveries}"

    # An executor can still pick up its rejected work item after the newer save.
    saved = path.read_bytes()
    await asyncio.wait_for(run_in_executor(None, rejected[0]), timeout=2)
    assert path.read_bytes() == saved


@pytest.mark.asyncio
async def test_distinct_fingerprints_open_separate_threads() -> None:
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(rate_limit_seconds=60))

    await worker._handle_record(
        _record(
            logger="mindroom.hooks",
            event="hook_failed",
            event_dict={"plugin_name": "p1", "error": "TimeoutError: slow"},
        )
    )
    await worker._handle_record(
        _record(
            logger="mindroom.hooks",
            event="hook_failed",
            event_dict={"plugin_name": "p2", "error": "TimeoutError: slow"},
        )
    )
    await worker._handle_record(
        _record(
            logger="mindroom.hooks",
            event="hook_failed",
            event_dict={"plugin_name": "p1", "error": "ValueError: bad value"},
        )
    )

    assert len(ctx.sent) == 3
    assert [msg["thread_id"] for msg in ctx.sent] == [None, None, None]
    assert "`mindroom.hooks (p1)`: `TimeoutError`" in ctx.sent[0]["text"]
    assert "`mindroom.hooks (p2)`: `TimeoutError`" in ctx.sent[1]["text"]
    assert "`mindroom.hooks (p1)`: `ValueError`" in ctx.sent[2]["text"]


@pytest.mark.asyncio
async def test_resolved_thread_reopens_with_link_and_resets_backoff(tmp_path: Path) -> None:
    clock = Clock()
    ctx = _ctx(state_root=tmp_path)
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )

    # Open $event-1, suppress one, sweep -> advances backoff to step 1 (30s window).
    await worker._handle_record(_record())
    await worker._handle_record(_record())
    clock.now = 10
    await worker._emit_sweep_summaries()
    assert len(ctx.sent) == 2

    # Cleared tag ({}) is still open -> stays in $event-1. Suppress one and resume -> step 2 (120s window).
    ctx.set_thread_resolved("!ops:localhost", "$event-1", cleared=True)
    await worker._handle_record(_record())
    clock.now = 40
    await worker._handle_record(_record())
    assert ctx.sent[2]["thread_id"] == "$event-1"

    # Mark $event-1 resolved -> next error after window resets backoff and opens new root with link.
    ctx.set_thread_resolved("!ops:localhost", "$event-1", resolved=True)
    clock.now = 160
    await worker._handle_record(_record())
    assert len(ctx.sent) == 4
    assert ctx.sent[3]["thread_id"] is None
    assert (
        "reoccurred: [previous resolved thread](https://matrix.to/#/%21ops%3Alocalhost/%24event-1)"
        in ctx.sent[3]["text"]
    )

    # Verify backoff was reset to base (10s), NOT 120s/720s!
    await worker._handle_record(_record())
    clock.now = 170
    await worker._emit_sweep_summaries()
    assert len(ctx.sent) == 5
    assert ctx.sent[4]["thread_id"] == "$event-4"


@pytest.mark.asyncio
async def test_sweep_resolution_ordering_drops_pre_resolve_and_reopens_post_resolve_with_count() -> None:
    # (a) Repeat BEFORE resolve -> sweep drops stale summary, keeps existing, next occurrence reopens WITH backlink.
    clock_a = Clock()
    ctx_a = _ctx()
    worker_a = ErrorNotifierWorker(
        ctx_a,
        NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock_a),
    )
    await worker_a._handle_record(_record(timestamp="2026-05-20T21:00:00+00:00"))
    await worker_a._handle_record(_record(timestamp="2026-05-20T21:00:02+00:00"))
    ctx_a.set_thread_resolved("!ops:localhost", "$event-1", resolved=True, set_at="2026-05-20T21:00:05+00:00")
    clock_a.now = 10
    await worker_a._emit_sweep_summaries()
    assert len(ctx_a.sent) == 1  # stale pre-resolution summary dropped

    await worker_a._handle_record(_record(timestamp="2026-05-20T21:00:12+00:00"))
    assert len(ctx_a.sent) == 2
    assert ctx_a.sent[1]["thread_id"] is None
    assert (
        "reoccurred: [previous resolved thread](https://matrix.to/#/%21ops%3Alocalhost/%24event-1)"
        in ctx_a.sent[1]["text"]
    )

    # (b) Resolve FIRST, then multi-error burst INSIDE backoff window -> sweep reopens WITH occurrences & backlink!
    clock_b = Clock()
    ctx_b = _ctx()
    worker_b = ErrorNotifierWorker(
        ctx_b,
        NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock_b),
    )
    await worker_b._handle_record(_record(timestamp="2026-05-20T21:00:00+00:00"))
    ctx_b.set_thread_resolved("!ops:localhost", "$event-1", resolved=True, set_at="2026-05-20T21:00:03+00:00")
    for sec in ("05", "06", "07"):
        await worker_b._handle_record(_record(timestamp=f"2026-05-20T21:00:{sec}+00:00"))
    clock_b.now = 10
    await worker_b._emit_sweep_summaries()
    assert len(ctx_b.sent) == 2
    assert ctx_b.sent[1]["thread_id"] is None
    assert "occurrences: 3 in last window" in ctx_b.sent[1]["text"]
    assert (
        "reoccurred: [previous resolved thread](https://matrix.to/#/%21ops%3Alocalhost/%24event-1)"
        in ctx_b.sent[1]["text"]
    )

    # Subsequent repeat bundles into the newly reopened $event-2 (not old $event-1).
    await worker_b._handle_record(_record(timestamp="2026-05-20T21:00:15+00:00"))
    clock_b.now = 20
    await worker_b._emit_sweep_summaries()
    assert len(ctx_b.sent) == 3
    assert ctx_b.sent[2]["thread_id"] == "$event-2"

    # Missing/unparseable set_at on resolved tag also fails safe and reopens instead of dropping.
    ctx_b.set_thread_resolved("!ops:localhost", "$event-2", resolved=True, set_at=None)
    await worker_b._handle_record(_record(timestamp="2026-05-20T21:00:25+00:00"))
    clock_b.now = 50
    await worker_b._emit_sweep_summaries()
    assert len(ctx_b.sent) == 4
    assert ctx_b.sent[3]["thread_id"] is None
    assert "%24event-2" in ctx_b.sent[3]["text"]
    assert "occurrences:" not in ctx_b.sent[3]["text"]  # single recurrence omits occurrences line


@pytest.mark.asyncio
async def test_sweep_recovers_failed_root_burst_when_matrix_recovers() -> None:
    clock = Clock()
    ctx = _ctx()
    ctx.send_raises = RuntimeError("homeserver down")
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )

    # Initial root fails during Matrix outage, and 2 more errors arrive in the window.
    await worker._handle_record(_record())
    await worker._handle_record(_record())
    await worker._handle_record(_record())

    # If Matrix is STILL down at sweep, emits nothing cleanly.
    clock.now = 10
    await worker._emit_sweep_summaries()
    assert ctx.sent == []

    # Another burst arrives, then Matrix recovers before sweep -> opens a real 🚨 root alert with occurrences count!
    await worker._handle_record(_record())
    await worker._handle_record(_record())
    ctx.send_raises = None
    clock.now = 20
    await worker._emit_sweep_summaries()
    assert len(ctx.sent) == 1
    assert ctx.sent[0]["thread_id"] is None
    assert ctx.sent[0]["text"].startswith("🚨 ")
    assert "occurrences: 2 in last window" in ctx.sent[0]["text"]

    # Subsequent repeat now rolls up inside the recovered root thread $event-1.
    await worker._handle_record(_record())
    clock.now = 30
    await worker._emit_sweep_summaries()
    assert len(ctx.sent) == 2
    assert ctx.sent[1]["thread_id"] == "$event-1"


@pytest.mark.asyncio
async def test_resolved_check_error_fails_safe_without_feedback_loop(caplog: pytest.LogCaptureFixture) -> None:
    clock = Clock()

    async def _log_during_query(_room: str, _ev: str, _key: str | None) -> None:
        logging.getLogger("mindroom.matrix.client").error({"event": "state_query_failed", "error": "502"})

    ctx = _ctx()
    ctx.query_state_raises = RuntimeError("502 Bad Gateway")
    ctx.on_query_state = _log_during_query
    received: list[ObservedError] = []
    install_error_log_handler(received.append)
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=5, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )
    try:
        await worker._handle_record(_record())
        clock.now = 5
        await worker._handle_record(_record())

        assert [msg["thread_id"] for msg in ctx.sent] == [None, "$event-1"]
        assert received == []
        assert "failed to query resolved state" in caplog.text
    finally:
        remove_installed_handlers()


@pytest.mark.asyncio
async def test_context_without_state_root_or_query_room_state_works_gracefully() -> None:
    sent: list[dict[str, object]] = []

    async def _send_message(
        room_id: str,
        text: str,
        *,
        thread_id: str | None = None,
    ) -> str:
        sent.append({"room_id": room_id, "text": text, "thread_id": thread_id})
        return f"$min-{len(sent)}"

    minimal_ctx = SimpleNamespace(
        event_name="bot:ready",
        matrix_admin=FakeMatrixAdmin({"#ops:localhost": "!ops:localhost"}),
        matrix_user_id="@router:localhost",
        send_message=_send_message,
    )
    clock = Clock()
    worker = ErrorNotifierWorker(
        minimal_ctx,  # type: ignore[arg-type]
        NotifierSettings(rate_limit_seconds=5, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )
    await worker._handle_record(_record())
    clock.now = 5
    await worker._handle_record(_record())
    assert [msg["thread_id"] for msg in sent] == [None, "$min-1"]


@pytest.mark.asyncio
async def test_async_retry_records_open_thread_for_subsequent_rollups() -> None:
    clock = Clock()
    ctx = _ctx()
    ctx.send_result = None

    async def _recover(_room_id: str) -> None:
        if ctx.sent:
            ctx.send_result = "$retried-root"

    async def _no_sleep(_seconds: float) -> None:
        return None

    ctx.on_send = _recover
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock, sleep=_no_sleep),
    )

    await worker._handle_record(_record())
    await asyncio.wait_for(asyncio.gather(*list(worker_module._retry_tasks)), timeout=1)
    assert len(ctx.sent) == 2

    await worker._handle_record(_record())
    clock.now = 10
    await worker._emit_sweep_summaries()
    assert len(ctx.sent) == 3
    assert ctx.sent[2]["thread_id"] == "$retried-root"


@pytest.mark.asyncio
async def test_correlation_cascade_across_turns_and_immediate_standalone_secondary() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=10, include_stack_traces=True),
        deps=WorkerDeps(clock=clock),
    )

    def _primary(corr_id: str) -> ObservedError:
        return _record(
            logger="mindroom.hooks",
            event="hook_failed",
            event_dict={"plugin_name": "voice", "correlation_id": corr_id, "error": "TimeoutError: slow"},
        )

    def _secondary(corr_id: str | None) -> ObservedError:
        event_dict: dict[str, object] = {"provider": "openrouter", "error": "ProviderUnavailable('cascade')"}
        if corr_id is not None:
            event_dict["correlation_id"] = corr_id
        return _record(
            logger="mindroom.ai",
            event="model_invocation_failed",
            event_dict=event_dict,
            exception=(
                "Traceback (most recent call last):\n"
                '  File "/app/mindroom/ai.py", line 1, in run\n'
                "    raise x\nProviderUnavailable: cascade\n"
            ),
        )

    # Turn 1 (t=0): Primary A opens $event-1; secondary B posts 🔗 inside $event-1 with stack extra.
    await worker._handle_record(_primary("turn-1"))
    clock.now = 1
    await worker._handle_record(_secondary("turn-1"))
    assert len(ctx.sent) == 2
    assert ctx.sent[0]["thread_id"] is None
    assert ctx.sent[1]["thread_id"] == "$event-1"
    assert "🔗 Related error (same turn) — `mindroom.ai (openrouter)`: `ProviderUnavailable`" in ctx.sent[1]["text"]
    assert "<details><summary>Stack trace</summary>" in ctx.sent[1]["text"]

    # Turn 2 (t=2, inside A's backoff window): A hits SUPPRESS yet records turn-2 -> $event-1;
    # B is throttled in $event-1 (no duplicate 🔗 AND no orphan top-level root for B!).
    clock.now = 2
    await worker._handle_record(_primary("turn-2"))
    await worker._handle_record(_secondary("turn-2"))
    assert len(ctx.sent) == 2

    # Turn 3 (t=12, after window): A posts rollup in $event-1 and B posts one new 🔗 in $event-1.
    clock.now = 12
    await worker._handle_record(_primary("turn-3"))
    await worker._handle_record(_secondary("turn-3"))
    assert len(ctx.sent) == 4
    assert ctx.sent[2]["thread_id"] == "$event-1"
    assert ctx.sent[3]["thread_id"] == "$event-1"
    assert "🔗 Related error (same turn)" in ctx.sent[3]["text"]

    # Standalone B IMMEDIATELY after (t=13, no correlation_id) has an untouched standalone bucket -> opens own root!
    clock.now = 13
    await worker._handle_record(_secondary(None))
    assert len(ctx.sent) == 5
    assert ctx.sent[4]["thread_id"] is None
    assert "🚨 `mindroom.ai (openrouter)`: `ProviderUnavailable`" in ctx.sent[4]["text"]

    # Expired correlation_id (>=60s) and resolved parent thread both open their own top-level threads.
    clock.now = 80
    await worker._handle_record(
        _record(
            logger="mindroom.tools",
            event="tool_failed",
            event_dict={"tool_name": "shell", "correlation_id": "turn-3", "error": "OSError: late"},
        )
    )
    assert ctx.sent[5]["thread_id"] is None

    ctx.set_thread_resolved("!ops:localhost", "$event-6", resolved=True)
    clock.now = 85
    await worker._handle_record(
        _record(
            logger="mindroom.storage",
            event="write_failed",
            event_dict={"correlation_id": "turn-3", "error": "OSError: disk"},
        )
    )
    assert ctx.sent[6]["thread_id"] is None


@pytest.mark.asyncio
async def test_run_loop_sweeps_under_continuous_traffic_and_quiet_window_resets_backoff() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=10),
        deps=WorkerDeps(clock=clock),
    )
    worker.start()
    try:
        # Error A opens $event-1 at t=0, then suppresses a repeat at t=1.
        worker.submit(_record(logger="mindroom.a", event="err_a"))
        await asyncio.wait_for(worker.queue.join(), timeout=1)
        clock.now = 1
        worker.submit(_record(logger="mindroom.a", event="err_a"))
        await asyncio.wait_for(worker.queue.join(), timeout=1)
        assert len(ctx.sent) == 1

        # Advance clock past A's window and immediately submit traffic on another logger (no wait_for timeout!).
        clock.now = 10
        worker.submit(_record(logger="mindroom.b", event="err_b"))
        await asyncio.wait_for(worker.queue.join(), timeout=1)

        assert len(ctx.sent) == 3
        assert ctx.sent[1]["thread_id"] is None  # err_b root
        assert ctx.sent[2]["thread_id"] == "$event-1"  # err_a sweep rollup (A now at step 1 -> 30s)

        # Quiet 30s window for A WITHOUT any sweep -> recurrence resets backoff to step 0 (10s base)!
        clock.now = 40
        await worker._handle_record(_record(logger="mindroom.a", event="err_a"))
        assert ctx.sent[3]["thread_id"] == "$event-1"
        assert "🔁 Recurred —" in ctx.sent[3]["text"]
        await worker._handle_record(_record(logger="mindroom.a", event="err_a"))
        clock.now = 50  # expires after 10s base window, proving backoff reset!
        await worker._emit_sweep_summaries()
        assert len(ctx.sent) == 5
        assert ctx.sent[4]["thread_id"] == "$event-1"
    finally:
        worker.cancel()
        await worker.wait_closed()


@pytest.mark.asyncio
async def test_live_emit_resume_reopen_includes_occurrences_count_and_backlink() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(
        ctx,
        NotifierSettings(rate_limit_seconds=10, extra_events=("test_burst_error",)),
        deps=WorkerDeps(clock=clock),
    )

    # Open thread, resolve it, suppress 3 repeats inside window, then 4th arrival triggers EMIT_RESUME.
    await worker._handle_record(_record(timestamp="2026-05-20T21:00:00+00:00"))
    ctx.set_thread_resolved("!ops:localhost", "$event-1", resolved=True, set_at="2026-05-20T21:00:01+00:00")
    for sec in ("02", "03", "04"):
        await worker._handle_record(_record(timestamp=f"2026-05-20T21:00:{sec}+00:00"))
    assert len(ctx.sent) == 1

    clock.now = 10
    await worker._handle_record(_record(timestamp="2026-05-20T21:00:10+00:00"))
    assert len(ctx.sent) == 2
    assert ctx.sent[1]["thread_id"] is None
    assert "occurrences: 4 in last window" in ctx.sent[1]["text"]
    assert (
        "reoccurred: [previous resolved thread](https://matrix.to/#/%21ops%3Alocalhost/%24event-1)"
        in ctx.sent[1]["text"]
    )


@pytest.mark.asyncio
async def test_thread_fallback_cascade_when_correlation_id_absent() -> None:
    clock = Clock()
    ctx = _ctx()
    worker = ErrorNotifierWorker(ctx, NotifierSettings(rate_limit_seconds=60), deps=WorkerDeps(clock=clock))

    def _err(
        logger: str,
        event: str,
        *,
        corr_id: str | None = None,
        room_id: str | None = "!src:localhost",
        thread_id: str | None = "$src-thread-1",
    ) -> ObservedError:
        event_dict: dict[str, object] = {"error": f"RuntimeError: {event}"}
        if corr_id is not None:
            event_dict["correlation_id"] = corr_id
        if room_id is not None:
            event_dict["room_id"] = room_id
        if thread_id is not None:
            event_dict["thread_id"] = thread_id
        return _record(logger=logger, event=event, event_dict=event_dict)

    # (a) Two distinct errors without correlation_id sharing (room_id, thread_id) within 5s bundle as 🔗.
    await worker._handle_record(_err("mindroom.ai", "ai_failed"))
    clock.now = 0.036
    await worker._handle_record(_err("mindroom.error_handling", "response_error_handled"))
    assert len(ctx.sent) == 2
    assert ctx.sent[0]["thread_id"] is None
    assert ctx.sent[1]["thread_id"] == "$event-1"
    assert ctx.sent[1]["text"].startswith("🔗 Related error (same turn) — `mindroom.error_handling`: `RuntimeError`")

    # Suppressed repeat of primary without correlation_id still refreshes thread fallback for a secondary within 5s.
    clock.now = 4.0
    await worker._handle_record(_err("mindroom.ai", "ai_failed"))
    clock.now = 4.5
    await worker._handle_record(_err("mindroom.response_turn", "turn_followup_failed"))
    assert len(ctx.sent) == 3
    assert ctx.sent[2]["thread_id"] == "$event-1"
    assert ctx.sent[2]["text"].startswith("🔗 Related error (same turn) — `mindroom.response_turn`: `RuntimeError`")

    # (b) After 5s from last primary refresh (t=4.0 + 5.0 = 9.0), a different error without corr_id opens its own root.
    clock.now = 9.0
    await worker._handle_record(_err("mindroom.response_turn", "turn_failed"))
    assert len(ctx.sent) == 4
    assert ctx.sent[3]["thread_id"] is None
    assert ctx.sent[3]["text"].startswith("🚨 `mindroom.response_turn`: `RuntimeError`")

    # (c) Two distinct errors with DIFFERENT correlation_ids in the same (room_id, thread_id) within 5s do NOT merge.
    clock.now = 15.0
    await worker._handle_record(_err("mindroom.hooks", "hook_a_failed", corr_id="turn-a"))
    clock.now = 16.0
    await worker._handle_record(_err("mindroom.tools", "tool_b_failed", corr_id="turn-b"))
    assert len(ctx.sent) == 6
    assert ctx.sent[4]["thread_id"] is None
    assert ctx.sent[5]["thread_id"] is None

    # (d) A primary with correlation_id followed within 5s by a secondary with correlation_id=None DOES bundle
    # into the most recent primary in that (room_id, thread_id) ($event-6 from turn-b).
    clock.now = 16.005
    await worker._handle_record(_err("mindroom.delivery", "delivery_failed", corr_id=None))
    assert len(ctx.sent) == 7
    assert ctx.sent[6]["thread_id"] == "$event-6"
    assert ctx.sent[6]["text"].startswith("🔗 Related error (same turn) — `mindroom.delivery`: `RuntimeError`")

    # room_id alone without thread_id must never falsely bundle unrelated errors.
    clock.now = 25.0
    await worker._handle_record(_err("mindroom.room_a", "room_err_a", thread_id=None))
    clock.now = 25.01
    await worker._handle_record(_err("mindroom.room_b", "room_err_b", thread_id=None))
    assert len(ctx.sent) == 9
    assert ctx.sent[7]["thread_id"] is None
    assert ctx.sent[8]["thread_id"] is None
