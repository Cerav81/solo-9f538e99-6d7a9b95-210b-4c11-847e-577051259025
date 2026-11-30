"""Durable, PostgreSQL-independent evidence for the legacy site.

Why this exists
---------------
The legacy site's PostgreSQL database is backed up and may later be restored to
an *older* point in time (that is the whole point of taking backups).  A plain
database restore is indistinguishable from "those numbers were never issued":
the rows are simply gone.  Re-opening the legacy range after such a restore
would re-issue numbers that the operator already confirmed and that may already
have been handed to the receiving site -- a duplicate serial.

This module keeps a second, append-only **evidence journal** in the legacy app's
own data volume, deliberately outside PostgreSQL and outside the database
backup:

* every serial that was confirmed to a caller (the response is only sent after
  the journal entry is fsynced);
* every seal result that was announced to the operator or handed to the new
  site, including the sealed ceiling and the released tail.

On startup the app compares the journal with the database.  A confirmed result
that is absent (or a sealed result that the database no longer carries) means an
older backup was restored; the site then refuses to issue numbers or to
seal/hand-over until a backup that contains those results is restored.

Crash safety
------------
The write order on every mutation is::

    DB transaction COMMIT  ->  append journal record + fsync  ->  HTTP response

so an announced result is always in the journal.  If the process dies between
the commit and the journal append, the response was never sent; on the next
startup the ``bootstrap`` pass adopts committed database rows that are not yet
in the journal.  A partially written trailing line (torn append) is truncated
during that startup pass.  Consequently, after an interrupted publish/seal with
an *unrestored* database the site simply resumes by the original rules, and no
false "missing result" is reported.

The journal is JSON Lines, append-only, one record per line.  Records are
idempotent by content and deduplicated when loaded.
"""
from __future__ import annotations

import fcntl
import json
import os
import threading
import uuid
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

JOURNAL_NAME = "evidence.jsonl"
RECORD_VERSION = 1
DEFAULT_EVIDENCE_DIRNAME = ".gsns-evidence"


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_tail(tail) -> dict | None:
    """Return the canonical ``{lo, hi, ceiling}`` form (or ``None``)."""
    if tail is None:
        return None
    return {
        "lo": int(tail["lo"]),
        "hi": int(tail["hi"]),
        "ceiling": int(tail["ceiling"]),
    }


@dataclass
class EvidenceState:
    """In-memory view of the journal."""

    releases: dict[int, dict] = field(default_factory=dict)
    seal: dict | None = None
    handovers: list[dict] = field(default_factory=list)
    corrupt: list[str] = field(default_factory=list)
    conflicts: list[str] = field(default_factory=list)


class EvidenceUnavailable(Exception):
    """The journal could not be written; callers must not acknowledge success."""


class EvidenceStore:
    """Append-only evidence journal stored in a directory of the app volume."""

    def __init__(self, directory: str | os.PathLike):
        self.dir = Path(directory)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.path = self.dir / JOURNAL_NAME
        self._lock = threading.RLock()
        self._state = EvidenceState()
        self._loaded_size = -1
        with self._lock:
            self._repair_and_load()

    # -- file primitives ---------------------------------------------------
    def _open(self, flags: int) -> int:
        try:
            return os.open(self.path, flags, 0o600)
        except OSError as exc:  # pragma: no cover - depends on volume health
            raise EvidenceUnavailable(f"cannot open evidence journal {self.path}: {exc}") from exc

    def _fsync_dir(self) -> None:
        try:
            fd = os.open(self.dir, os.O_RDONLY)
        except OSError:
            return
        try:
            os.fsync(fd)
        except OSError:
            pass
        finally:
            os.close(fd)

    def _repair_and_load(self) -> None:
        """Load the journal, truncating only a torn trailing record.

        A torn *trailing* line is the expected crash artefact of an append and
        is removed.  An invalid line in the middle means the journal itself was
        damaged; it is kept and reported so protection can pause rather than
        silently under-report confirmed results.
        """
        created = not self.path.exists()
        fd = self._open(os.O_RDWR | os.O_CREAT)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            chunks = []
            while True:
                chunk = os.read(fd, 65536)
                if not chunk:
                    break
                chunks.append(chunk)
            raw = b"".join(chunks)
            if raw and not raw.endswith(b"\n"):
                cut = raw.rfind(b"\n") + 1  # 0 when there is no newline at all
                os.ftruncate(fd, cut)
                os.fsync(fd)
                raw = raw[:cut]
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
        if created:
            self._fsync_dir()

        state = EvidenceState()
        for line_no, line in enumerate(raw.splitlines(), 1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except (ValueError, UnicodeDecodeError):
                state.corrupt.append(f"line {line_no}: not valid JSON")
                continue
            if not isinstance(record, dict):
                state.corrupt.append(f"line {line_no}: not a JSON object")
                continue
            self._apply(state, record, line_no=line_no)
        self._state = state
        try:
            self._loaded_size = self.path.stat().st_size
        except OSError:
            self._loaded_size = 0

    def _append_locked(self, record: dict) -> dict:
        line = json.dumps(record, ensure_ascii=False, separators=(",", ":"),
                          sort_keys=True) + "\n"
        data = line.encode("utf-8")
        fd = self._open(os.O_WRONLY | os.O_CREAT | os.O_APPEND)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            view = memoryview(data)
            while view:
                written = os.write(fd, view)
                view = view[written:]
            os.fsync(fd)
        except OSError as exc:  # pragma: no cover - depends on volume health
            raise EvidenceUnavailable(f"cannot append to {self.path}: {exc}") from exc
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)
        self._apply(self._state, record)
        try:
            self._loaded_size = self.path.stat().st_size
        except OSError:
            self._loaded_size = 0
        return record

    def _apply(self, state: EvidenceState, record: dict, *, line_no: int | None = None) -> None:
        if record.get("v") != RECORD_VERSION:
            state.corrupt.append(
                f"line {line_no}: unsupported record version {record.get('v')!r}"
            )
            return
        kind = record.get("kind")
        if kind == "release":
            serial = record.get("serial")
            if not isinstance(serial, int):
                state.corrupt.append(f"line {line_no}: release without integer serial")
                return
            state.releases.setdefault(serial, record)
        elif kind == "seal":
            ceiling = record.get("ceiling")
            if not isinstance(ceiling, int):
                state.corrupt.append(f"line {line_no}: seal without integer ceiling")
                return
            wanted = {"ceiling": ceiling, "tail": normalize_tail(record.get("tail"))}
            current = state.seal
            if current is None:
                state.seal = record
            else:
                have = {
                    "ceiling": int(current["ceiling"]),
                    "tail": normalize_tail(current.get("tail")),
                }
                if have != wanted:
                    # A retried seal may legitimately record a *higher* ceiling
                    # (more legacy numbers committed before it won the lock).
                    # A lower or differently-shaped seal means two histories
                    # disagree: fail closed and report it.
                    if wanted["ceiling"] > have["ceiling"] and wanted["tail"] is None:
                        state.seal = record
                    else:
                        state.conflicts.append(
                            f"seal evidence disagrees: {have} vs {wanted}"
                        )
        elif kind == "handover":
            tail = normalize_tail(record.get("tail"))
            if tail is None and record.get("ceiling") is not None:
                tail = None
            key = (
                tail,
                record.get("ceiling"),
                record.get("source"),
                record.get("peer"),
            )
            for existing in state.handovers:
                if (
                    normalize_tail(existing.get("tail")),
                    existing.get("ceiling"),
                    existing.get("source"),
                    existing.get("peer"),
                ) == key:
                    return
            state.handovers.append(record)
        else:
            state.corrupt.append(f"line {line_no}: unknown record kind {kind!r}")

    # -- public API --------------------------------------------------------
    def state(self) -> EvidenceState:
        # Another process (or a previous incarnation sharing this volume) may
        # have appended since we loaded.  The journal is append-only, so a size
        # change simply triggers a fresh full load.  Protection decisions must
        # never rely on a stale view.
        try:
            size = self.path.stat().st_size
        except OSError:
            size = self._loaded_size
        if size != self._loaded_size:
            with self._lock:
                if self.path.exists() and self.path.stat().st_size != self._loaded_size:
                    self._repair_and_load()
        return self._state

    def record_release(self, serial: int, *, site: str, title: str | None = None,
                       client_ref: str | None = None, source: str = "publish") -> dict:
        with self._lock:
            existing = self.state().releases.get(int(serial))
            if existing is not None:
                return existing
            return self._append_locked({
                "v": RECORD_VERSION,
                "id": uuid.uuid4().hex,
                "at": _now(),
                "kind": "release",
                "serial": int(serial),
                "site": site,
                "title": title,
                "client_ref": client_ref,
                "source": source,
            })

    def record_seal(self, *, ceiling: int, tail, site: str,
                    source: str = "seal") -> dict:
        with self._lock:
            existing = self.state().seal
            if existing is not None:
                return existing
            return self._append_locked({
                "v": RECORD_VERSION,
                "id": uuid.uuid4().hex,
                "at": _now(),
                "kind": "seal",
                "site": site,
                "ceiling": int(ceiling),
                "tail": normalize_tail(tail),
                "source": source,
            })

    def record_handover(self, *, tail, ceiling: int | None, site: str,
                        peer: str | None = None, source: str = "handover") -> dict:
        with self._lock:
            return self._append_locked({
                "v": RECORD_VERSION,
                "id": uuid.uuid4().hex,
                "at": _now(),
                "kind": "handover",
                "site": site,
                "ceiling": None if ceiling is None else int(ceiling),
                "tail": normalize_tail(tail),
                "peer": peer,
                "source": source,
            })

    def summary(self, *, limit: int = 500) -> dict:
        st = self.state()
        serials = sorted(st.releases)
        return {
            "active": True,
            "path": str(self.path),
            "confirmed_release_count": len(serials),
            "confirmed_releases": serials[:limit],
            "truncated": len(serials) > limit,
            "seal": None if st.seal is None else {
                "ceiling": int(st.seal["ceiling"]),
                "tail": normalize_tail(st.seal.get("tail")),
                "source": st.seal.get("source"),
                "at": st.seal.get("at"),
            },
            "handovers": st.handovers[-20:],
            "corrupt": st.corrupt,
            "conflicts": st.conflicts,
        }


def default_evidence_dir(site: str) -> Path:
    """Fallback location when ``EVIDENCE_DIR`` is not set (local/dev runs)."""
    return Path.cwd() / DEFAULT_EVIDENCE_DIRNAME / site
