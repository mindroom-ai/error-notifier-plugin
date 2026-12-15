# ruff: noqa: D103, SLF001
"""Import and reload tests for the error-notifier hooks module."""

from __future__ import annotations

import asyncio
import importlib
import logging
import sys
from pathlib import Path
from types import ModuleType

import pytest
from conftest import FakeHookContext, remove_installed_handlers, stall_next_fsync
from error_notifier_test_import import hooks
from error_notifier_test_import import log_handler as log_handler_module
from error_notifier_test_import import thread_store as thread_store_module
from error_notifier_test_import import worker as worker_module
from error_notifier_test_import.log_handler import HANDLER_NAME
from error_notifier_test_import.models import NotifierSettings, ObservedError
from error_notifier_test_import.worker import WorkerDeps
from mindroom import runtime_shutdown
from mindroom.hooks.decorators import get_hook_metadata, iter_module_hooks
from mindroom.plugin_api import EVENT_BOT_READY
from mindroom.tool_system.plugins import _cancel_module_tasks


@pytest.fixture(autouse=True)
def _isolate_process_closers(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(runtime_shutdown, "_PROCESS_SHUTDOWN_CLOSERS", [])


def _reload_notifier(monkeypatch: pytest.MonkeyPatch) -> tuple[ModuleType, ModuleType]:
    # Like MindRoom, install fresh module objects rather than re-executing the old globals.
    for replaced in (hooks, worker_module, log_handler_module, thread_store_module):
        package_name, _, attr = replaced.__name__.rpartition(".")
        monkeypatch.delattr(sys.modules[package_name], attr)
        monkeypatch.delitem(sys.modules, replaced.__name__)
    importlib.import_module(hooks.__name__)
    return importlib.import_module(worker_module.__name__), importlib.import_module(thread_store_module.__name__)


def test_importing_hooks_buffers_errors_until_the_worker_starts() -> None:
    worker_module.cancel_worker()
    module = importlib.reload(hooks)
    module._buffer.clear()
    try:
        logging.getLogger("mindroom.orchestrator").error("config_update_failed")

        assert [record.event for record in module._buffer] == ["config_update_failed"]
        assert sum(handler.get_name() == HANDLER_NAME for handler in logging.getLogger().handlers) == 1
    finally:
        remove_installed_handlers()


def test_ready_is_the_only_hook_and_is_explicitly_service_scoped() -> None:
    [callback] = iter_module_hooks(hooks)
    metadata = get_hook_metadata(callback)

    assert metadata is not None
    assert metadata.event_name == EVENT_BOT_READY
    assert metadata.hook_name == "error-notifier-ready"
    assert metadata.scope == "service"
    assert metadata.agents is None


@pytest.mark.asyncio
async def test_alerts_and_in_send_suppression_survive_a_plugin_hot_reload() -> None:
    worker_module.cancel_worker()
    send_started = asyncio.Event()
    release_send = asyncio.Event()

    async def _log_during_send(room_id: str) -> None:
        if not send_started.is_set():
            send_started.set()
            await release_send.wait()
        logging.getLogger("mindroom.matrix.client_delivery").error(
            {
                "event": "matrix_message_send_failed",
                "room_id": room_id,
                "error": "502 Bad Gateway",
                "cache_bypass": False,
            },
        )

    ctx = FakeHookContext(
        settings={"ops_room": "!ops:localhost", "extra_events": ["hot_reload_probe"]},
        on_send=_log_during_send,
    )
    module = importlib.reload(hooks)
    old_worker = None
    try:
        await module.handle_bot_ready(ctx)
        old_worker = worker_module.current_worker()
        assert old_worker is not None

        logging.getLogger("mindroom.orchestrator").error({"event": "first_probe"})
        await asyncio.wait_for(send_started.wait(), timeout=1)

        # Hot reload imports fresh modules without bot:ready while old_worker is still mid-send.
        importlib.reload(log_handler_module)
        importlib.reload(worker_module)
        reloaded_hooks = importlib.reload(hooks)

        release_send.set()
        await asyncio.wait_for(old_worker.queue.join(), timeout=1)
        assert list(reloaded_hooks._buffer) == []

        old_worker.cancel()
        await old_worker.wait_closed()
        old_worker = None

        # Resuming after reload still delivers alerts and shares the handed-over ContextVar.
        logging.getLogger("mindroom.orchestrator").error("hot_reload_probe")
        for _ in range(100):
            if len(ctx.sent) >= 2:
                break
            await asyncio.sleep(0.01)
        resumed_worker = worker_module.current_worker()
        assert resumed_worker is not None
        await asyncio.wait_for(resumed_worker.queue.join(), timeout=1)

        assert [message["room_id"] for message in ctx.sent] == ["!ops:localhost", "!ops:localhost"]
        assert "first_probe" in ctx.sent[0]["text"]
        assert "hot_reload_probe" in ctx.sent[1]["text"]
        assert all("matrix_message_send_failed" not in msg["text"] for msg in ctx.sent)
    finally:
        release_send.set()
        if old_worker is not None:
            old_worker.cancel()
            await old_worker.wait_closed()
        worker = worker_module.current_worker()
        worker_module.cancel_worker()
        if worker is not None:
            await worker.wait_closed()
        remove_installed_handlers()


@pytest.mark.asyncio
@pytest.mark.parametrize("state_root_raises", [False, True], ids=["fresh-writer", "unavailable-state-root"])
async def test_hot_reload_during_save_uses_accepted_state_and_preserves_disk_order(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, state_root_raises: bool
) -> None:
    worker_module.cancel_worker()
    sent_after_reload = asyncio.Event()
    state_root_reads = 0

    def _state_root(_ctx: FakeHookContext) -> Path:
        nonlocal state_root_reads
        state_root_reads += 1
        if state_root_raises and state_root_reads > 1:
            raise OSError("synthetic state directory failure")
        return tmp_path

    async def _send(_room: str) -> None:
        if ctx.sent:
            sent_after_reload.set()

    ctx = FakeHookContext(
        state_root=tmp_path, settings={"ops_room": "!ops:localhost", "extra_events": ["reload_probe"]}, on_send=_send
    )
    monkeypatch.setattr(FakeHookContext, "state_root", property(_state_root))
    module = importlib.reload(hooks)
    await module.handle_bot_ready(ctx)
    old_worker = worker_module.current_worker()
    assert old_worker is not None
    probe = logging.getLogger("mindroom.orchestrator")
    record = ObservedError(logger=probe.name, level="error", event="reload_probe", timestamp=None)
    room = "!ops:localhost"
    fresh_worker = None
    previous_errors: list[str | None] = []
    try:
        with stall_next_fsync(monkeypatch) as (started, release):
            probe.error({"event": "reload_probe", "error": "before reload"})
            await asyncio.wait_for(started.wait(), timeout=2)
            _cancel_module_tasks((worker_module,))  # The loader does not await cancelled tasks.
            fresh_worker, fresh_store = _reload_notifier(monkeypatch)
            write_snapshot = fresh_store._write_snapshot

            def _write(path: Path, snapshot: object) -> None:
                entry = fresh_store.ThreadStore(tmp_path).get(room, record.fingerprint)
                previous_errors.append(entry.last_error if entry is not None else None)
                write_snapshot(path, snapshot)

            monkeypatch.setattr(fresh_store, "_write_snapshot", _write)
            probe.error({"event": "reload_probe", "error": "after reload"})
            await asyncio.wait_for(sent_after_reload.wait(), timeout=2)
            resumed = fresh_worker.current_worker()
            assert resumed is not None
            assert [msg["thread_id"] for msg in ctx.sent] == [None, "$event-1"]
            shutdown = asyncio.create_task(runtime_shutdown.run_process_shutdown_closers())
            try:
                await asyncio.sleep(0)
                assert not shutdown.done()
                assert not release.is_set() and not (tmp_path / "open_threads.json").exists()
            finally:
                release.set()
                await asyncio.wait_for(shutdown, timeout=2)

        assert previous_errors == ["before reload"], "the fresh writer must run after the predecessor replaces the file"
        assert state_root_reads == 1
        entry = fresh_store.ThreadStore(tmp_path).get(room, record.fingerprint)
        assert entry is not None and (entry.thread_id, entry.last_error) == ("$event-1", "after reload")
    finally:
        worker_module.cancel_worker()
        await old_worker.wait_closed()
        if fresh_worker is not None:
            worker = fresh_worker.current_worker()
            fresh_worker.cancel_worker()
            if worker is not None:
                await worker.wait_closed()
        remove_installed_handlers()


@pytest.mark.asyncio
async def test_process_shutdown_drains_save_from_reloaded_plugin(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    worker_module.cancel_worker()
    module = importlib.reload(hooks)
    ctx = FakeHookContext(
        state_root=tmp_path, settings={"ops_room": "!ops:localhost", "extra_events": ["shutdown_probe"]}
    )
    await module.handle_bot_ready(ctx)
    old = worker_module.current_worker()
    assert old is not None
    _cancel_module_tasks((worker_module,))
    await old.wait_closed()

    fresh_worker, _ = _reload_notifier(monkeypatch)
    path = tmp_path / thread_store_module.OPEN_THREADS_FILENAME
    try:
        with stall_next_fsync(monkeypatch) as (started, release):
            logging.getLogger("mindroom.orchestrator").error("shutdown_probe")
            await asyncio.wait_for(started.wait(), timeout=2)
            worker = fresh_worker.current_worker()
            assert worker is not None and worker.task is not None

            # MindRoom awaits these closers before returning from the runtime and releasing runtime.lock.
            shutdown = asyncio.create_task(runtime_shutdown.run_process_shutdown_closers())
            try:
                await asyncio.sleep(0)
                assert not shutdown.done(), "runtime shutdown returned before the accepted write finished"
                assert not release.is_set() and not path.exists()
            finally:
                release.set()
                await asyncio.wait_for(shutdown, timeout=2)

        assert worker.task.cancelled()
        record = ObservedError(logger="mindroom.orchestrator", level="error", event="shutdown_probe", timestamp=None)
        saved = thread_store_module.ThreadStore(tmp_path).get("!ops:localhost", record.fingerprint)
        assert saved is not None and saved.thread_id == "$event-1"
    finally:
        worker_module.cancel_worker()
        worker = fresh_worker.current_worker()
        fresh_worker.cancel_worker()
        if worker is not None:
            await worker.wait_closed()
        remove_installed_handlers()


@pytest.mark.asyncio
@pytest.mark.parametrize("cancel_waiter", [False, True], ids=["ordinary", "cancelled"])
async def test_replacement_close_drains_inherited_save(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, cancel_waiter: bool
) -> None:
    ctx = FakeHookContext(state_root=tmp_path)
    settings = NotifierSettings(ops_room="!ops:localhost", extra_events=("close_probe",))
    record = ObservedError(logger="mindroom.orchestrator", level="error", event="close_probe", timestamp=None)
    old = worker_module.ErrorNotifierWorker(ctx, settings)
    old.start()
    try:
        with stall_next_fsync(monkeypatch) as (started, release):
            old.submit(record)
            await asyncio.wait_for(started.wait(), timeout=2)
            _cancel_module_tasks((worker_module,))
            replacement = worker_module.ErrorNotifierWorker(ctx, settings, previous_store=old._thread_store)
            closing = asyncio.create_task(replacement.wait_closed())
            try:
                await asyncio.sleep(0)
                if cancel_waiter:
                    closing.cancel()
                    await asyncio.sleep(0)
                assert not release.is_set()
                assert not closing.done(), "replacement closed before its inherited save finished"
            finally:
                release.set()
                [result] = await asyncio.wait_for(asyncio.gather(closing, return_exceptions=True), timeout=2)

        if cancel_waiter:
            assert isinstance(result, asyncio.CancelledError)
        else:
            assert result is None
        saved = thread_store_module.ThreadStore(tmp_path).get("!ops:localhost", record.fingerprint)
        assert saved is not None and saved.thread_id == "$event-1"
    finally:
        old.cancel()
        await old.wait_closed()


@pytest.mark.asyncio
async def test_hot_reload_cancels_pending_retry_tasks() -> None:
    worker_module.cancel_worker()
    retry_sleeping = asyncio.Event()
    release_retry = asyncio.Event()

    async def _sleep(_seconds: float) -> None:
        retry_sleeping.set()
        await release_retry.wait()

    ctx = FakeHookContext(send_result=None)
    worker = worker_module.start_worker(
        ctx,
        NotifierSettings(ops_room="!ops:localhost", extra_events=("reload_retry_probe",)),
        deps=WorkerDeps(sleep=_sleep),
    )
    try:
        worker.submit(
            ObservedError(
                logger="mindroom.orchestrator",
                level="error",
                event="reload_retry_probe",
                timestamp="2026-11-22T20:45:32+00:00",
            ),
        )
        await asyncio.wait_for(retry_sleeping.wait(), timeout=1)
        [retry_task] = list(worker_module._retry_tasks)

        # MindRoom invokes _cancel_module_tasks on replaced plugin modules during hot reload.
        _cancel_module_tasks((worker_module,))
        release_retry.set()
        await worker.wait_closed()

        assert retry_task.cancelled()
        assert len(ctx.sent) == 1
    finally:
        release_retry.set()
        worker_module.cancel_worker()
        await worker.wait_closed()
