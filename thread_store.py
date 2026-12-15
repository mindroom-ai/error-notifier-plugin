"""Room-scoped open thread persistence and same-turn correlation tracking."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import tempfile
import time
from collections.abc import Callable
from concurrent.futures import Future
from dataclasses import dataclass, field
from pathlib import Path

from .models import ErrorFingerprint, non_empty_str

OPEN_THREADS_FILENAME = "open_threads.json"
MAX_THREADS_PER_ROOM = 500
CORRELATION_TTL_SECONDS = 60.0
CORRELATION_MAX_ENTRIES = 500
_WARNING_LOGGER = logging.getLogger("mindroom.plugins.error_notifier.worker")


@dataclass(frozen=True, slots=True)
class OpenThread:
    """One tracked open alert thread for a room and error fingerprint."""

    thread_id: str
    last_error: str | None = None
    last_seen_at: str = ""


@dataclass(frozen=True, slots=True)
class CorrelationEntry:
    """One active same-turn correlation mapping to a primary alert thread."""

    thread_id: str
    primary_fingerprint: ErrorFingerprint
    expires_at: float


type _Rooms = dict[str, dict[str, OpenThread]]


@dataclass(slots=True)
class _StoredThreads:
    """Loop-owned data shared across worker generations, not the code that saves it."""

    path: Path | None
    rooms: _Rooms = field(default_factory=dict)
    pending: asyncio.Future[None] | None = None


async def await_completion[T](future: asyncio.Future[T]) -> T:
    """Defer caller cancellation (including repeated requests) until the operation is done."""
    try:
        return await asyncio.shield(future)
    except asyncio.CancelledError:
        while not future.done():
            try:
                await asyncio.shield(future)
            except asyncio.CancelledError:
                continue
        future.result()
        raise


class ThreadStore:
    """Persist `room_id -> canonical_fingerprint -> OpenThread` and track recent correlations."""

    def __init__(
        self,
        state_root: Path | None = None,
        *,
        max_per_room: int = MAX_THREADS_PER_ROOM,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        path = None if state_root is None else state_root / OPEN_THREADS_FILENAME
        self._max_per_room = max(1, max_per_room)
        self._clock = clock
        self._correlations: dict[tuple[str, str], CorrelationEntry] = {}
        self._cascade_emits: dict[tuple[str, ErrorFingerprint], float] = {}
        self._stored = _StoredThreads(path)
        if path is not None:
            self._load(path)

    @classmethod
    def from_context(
        cls, ctx: object, *, clock: Callable[[], float] = time.monotonic, previous: ThreadStore | None = None
    ) -> ThreadStore:
        """Reuse the same context's persistent state, or resolve its state root with an in-memory fallback."""
        if previous is not None and previous._stored.path is not None:
            # Do not re-access the filesystem through ctx.state_root or load a potentially stale snapshot.
            store = cls(clock=clock)
            store._stored = previous._stored
            return store
        try:
            raw = getattr(ctx, "state_root", None)
        except Exception as exc:
            _WARNING_LOGGER.warning("error-notifier failed to read ctx.state_root: %s", exc)
            raw = None
        root = raw if isinstance(raw, Path) else (Path(raw) if isinstance(raw, str) and raw.strip() else None)
        return cls(root, clock=clock)

    def get(self, room_id: str, fingerprint: ErrorFingerprint) -> OpenThread | None:
        """Return the open thread recorded for `(room_id, fingerprint)`, if any."""
        return self._stored.rooms.get(room_id, {}).get(fingerprint.canonical())

    async def wait_persisted(self) -> None:
        """Drain all saves accepted so far, including those from a replaced worker."""
        if (pending := self._stored.pending) is not None:
            await await_completion(pending)

    async def record(
        self, room_id: str, fingerprint: ErrorFingerprint, thread_id: str, last_error: str | None, last_seen_at: str
    ) -> OpenThread:
        """Record or update the open thread for `(room_id, fingerprint)` and persist."""
        room_map = self._stored.rooms.setdefault(room_id, {})
        key = fingerprint.canonical()
        room_map.pop(key, None)
        entry = OpenThread(thread_id, last_error, last_seen_at)
        room_map[key] = entry
        self._prune_room(room_map)
        await self._persist()
        return entry

    def record_correlation(
        self,
        room_id: str,
        corr_id: str | None,
        thread_id: str,
        primary_fingerprint: ErrorFingerprint,
        ttl_seconds: float = CORRELATION_TTL_SECONDS,
    ) -> None:
        """Record or refresh a same-turn correlation mapping."""
        if not corr_id:
            return
        now = self._clock()
        self._prune_correlations(now)
        key = (room_id, corr_id)
        self._correlations.pop(key, None)
        self._correlations[key] = CorrelationEntry(thread_id, primary_fingerprint, now + ttl_seconds)
        while len(self._correlations) > CORRELATION_MAX_ENTRIES:
            self._correlations.pop(next(iter(self._correlations)))

    def lookup_correlation(self, room_id: str, corr_id: str | None) -> CorrelationEntry | None:
        """Return an unexpired correlation entry for `(room_id, corr_id)`, if any."""
        if not corr_id:
            return None
        self._prune_correlations(self._clock())
        return self._correlations.get((room_id, corr_id))

    def forget_correlation(self, room_id: str, corr_id: str) -> None:
        """Forget one correlation mapping."""
        self._correlations.pop((room_id, corr_id), None)

    def is_cascade_throttled(self, thread_id: str, fingerprint: ErrorFingerprint, window_seconds: int) -> bool:
        """Return whether a cascade reply for `(thread_id, fingerprint)` was already sent in this window."""
        now = self._clock()
        self._prune_cascade_emits(now, window_seconds)
        last = self._cascade_emits.get((thread_id, fingerprint))
        return last is not None and now - last < max(1, window_seconds)

    def record_cascade_emit(self, thread_id: str, fingerprint: ErrorFingerprint, window_seconds: int) -> None:
        """Record a cascade reply emission timestamp for `(thread_id, fingerprint)`."""
        now = self._clock()
        self._prune_cascade_emits(now, window_seconds)
        key = (thread_id, fingerprint)
        self._cascade_emits.pop(key, None)
        self._cascade_emits[key] = now
        while len(self._cascade_emits) > CORRELATION_MAX_ENTRIES:
            self._cascade_emits.pop(next(iter(self._cascade_emits)))

    def _prune_correlations(self, now: float) -> None:
        for key in [k for k, e in self._correlations.items() if now >= e.expires_at]:
            self._correlations.pop(key, None)

    def _prune_cascade_emits(self, now: float, window_seconds: int) -> None:
        ttl = max(1, window_seconds)
        for key in [k for k, ts in self._cascade_emits.items() if now - ts >= ttl]:
            self._cascade_emits.pop(key, None)

    def _prune_room(self, room_map: dict[str, OpenThread]) -> None:
        excess = len(room_map) - self._max_per_room
        if excess <= 0:
            return
        oldest = sorted(enumerate(room_map.items()), key=lambda item: (item[1][1].last_seen_at, item[0]))[:excess]
        for _, (fp_key, _) in oldest:
            room_map.pop(fp_key, None)

    async def _persist(self) -> None:
        stored = self._stored
        if (path := stored.path) is None:
            return
        # The maps are detached; their OpenThread values are immutable.
        snapshot = {room_id: entries.copy() for room_id, entries in stored.rooms.items()}
        loop = asyncio.get_running_loop()
        previous = stored.pending
        stored.pending = saved = loop.create_future()
        try:
            # Every accepted snapshot gets its turn, even if its caller is cancelled while queued.
            try:
                if previous is not None:
                    await await_completion(previous)
            finally:
                # ThreadPoolExecutor can enqueue the callable and then fail to start a thread.
                admitted: Future[bool] = Future()

                def _write_if_admitted() -> None:
                    if admitted.result():
                        _write_snapshot(path, snapshot)

                writing = None
                try:
                    writing = loop.run_in_executor(None, _write_if_admitted)
                except RuntimeError:
                    _WARNING_LOGGER.warning(
                        "error-notifier failed to persist open threads: executor submission rejected"
                    )
                finally:
                    admitted.set_result(writing is not None)
                if writing is not None:
                    await await_completion(writing)
        finally:
            saved.set_result(None)
            if stored.pending is saved:
                stored.pending = None

    def _load(self, path: Path) -> None:
        if not path.exists():
            return
        try:
            raw = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
            _WARNING_LOGGER.warning("error-notifier failed to load %s; starting fresh: %s", path, exc)
            return
        if not isinstance(raw, dict):
            _WARNING_LOGGER.warning("error-notifier found invalid %s format; starting fresh", OPEN_THREADS_FILENAME)
            return

        loaded: _Rooms = {}
        corrupt = 0
        for room_id, entries in raw.items():
            if not isinstance(room_id, str) or not isinstance(entries, dict):
                corrupt += 1
                continue
            parsed: dict[str, OpenThread] = {}
            for fp_key, item in entries.items():
                if isinstance(fp_key, str) and (entry := _parse_open_thread(item)) is not None:
                    parsed[fp_key] = entry
                else:
                    corrupt += 1
            if parsed:
                self._prune_room(parsed)
                loaded[room_id] = parsed
        if corrupt:
            _WARNING_LOGGER.warning("error-notifier skipped %d corrupt entries while loading %s", corrupt, path)
        self._stored.rooms = loaded


def _write_snapshot(path: Path, snapshot: _Rooms) -> None:
    payload = {
        room_id: {
            k: {"thread_id": e.thread_id, "last_error": e.last_error, "last_seen_at": e.last_seen_at}
            for k, e in entries.items()
        }
        for room_id, entries in snapshot.items()
    }
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(dir=path.parent, prefix=".open_threads.", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as handle:
                json.dump(payload, handle, indent=2, sort_keys=True)
                handle.flush()
                os.fsync(handle.fileno())
            os.replace(tmp_name, path)
        except BaseException:
            with contextlib.suppress(OSError):
                os.unlink(tmp_name)
            raise
    except OSError as exc:
        _WARNING_LOGGER.warning("error-notifier failed to persist open threads: %s", exc)


def _parse_open_thread(item: object) -> OpenThread | None:
    if not isinstance(item, dict) or (thread_id := non_empty_str(item.get("thread_id"))) is None:
        return None
    last_error = item.get("last_error") if isinstance(item.get("last_error"), str) else None
    last_seen = item.get("last_seen_at") if isinstance(item.get("last_seen_at"), str) else ""
    return OpenThread(thread_id, last_error, last_seen)
