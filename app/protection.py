"""Restore protection for the legacy site.

The legacy PostgreSQL database is backed up and may be restored to an older
point in time.  The app must notice that confirmed results are missing and stop
issuing numbers / sealing / handing over until a backup that contains them is
restored.  The authoritative list of confirmed results lives in the evidence
journal (app/evidence.py) on the app data volume, independent of the database
backup.

Definitions used here
---------------------
*confirmed release*
    A serial whose allocation transaction committed **and** for which an
    evidence record was fsynced before the HTTP response was sent.  Records
    appended by the startup bootstrap for committed-but-never-answered rows are
    also treated as confirmed (the number is spent either way; never re-issue).
*confirmed seal*
    The sealed ceiling and released tail recorded in the journal.  It is
    written immediately after the seal transaction commits and before any
    response or hand-over, so anything the operator or the new site ever saw is
    durable independently of the database.

A database is considered *restored from an older backup* when a confirmed
serial is absent, or when the recorded seal (sealed flag / ceiling / tail) does
not match the journal.  While that holds, ``issuing_paused`` is true and every
legacy mutation is refused with ``restore_pending``.
"""
from __future__ import annotations

import hashlib
from datetime import datetime, timezone
from pathlib import Path

from sqlalchemy import text

from . import db, numbering
from .evidence import EvidenceStore, normalize_tail, DEFAULT_EVIDENCE_DIRNAME


class RestorePending(numbering.NumberingError):
    """Legacy numbering is paused until a backup with the confirmed data is back."""

    code = "restore_pending"
    http_status = 409

    def __init__(self, message: str, snapshot: dict | None = None):
        super().__init__(message)
        self.snapshot = snapshot


class EvidenceWriteFailed(numbering.NumberingError):
    """The evidence journal could not be written; do not acknowledge success."""

    code = "evidence_unavailable"
    http_status = 503


def _now() -> str:
    return datetime.now(timezone.utc).isoformat()


def _db_serials(conn) -> set[int]:
    return {int(r[0]) for r in conn.execute(text("SELECT serial FROM releases"))}


def _db_release_rows(conn) -> list[tuple]:
    return list(
        conn.execute(text("SELECT serial, site, title, client_ref FROM releases ORDER BY serial"))
    )


def observed_state(conn) -> dict:
    """Read the seal facts the database currently carries."""
    sealed = db.get_state(conn, numbering.K_SEALED) == "1"
    ceiling = numbering._int(db.get_state(conn, numbering.K_CEILING))
    tail = numbering._json(db.get_state(conn, numbering.K_TAIL))
    return {
        "sealed": sealed,
        "ceiling": ceiling,
        "tail": normalize_tail(tail),
    }


def bootstrap(conn, store: EvidenceStore, *, site: str) -> dict:
    """Adopt committed database facts that are not yet in the journal.

    This is what makes an interrupted publish/seal safe when the database was
    *not* restored: the transaction committed but the process died before the
    evidence append, so the result was never announced.  Adopting it on the
    next start keeps the journal complete (and simply resumes by the normal
    rules).  It can never invent a result the database does not have.
    """
    adopted_releases = []
    state = store.state()
    for serial, row_site, title, client_ref in _db_release_rows(conn):
        serial = int(serial)
        if serial in state.releases:
            continue
        store.record_release(
            serial,
            site=row_site or site,
            title=title,
            client_ref=client_ref,
            source="startup-adopt",
        )
        adopted_releases.append(serial)

    adopted_seal = False
    if state.seal is None:
        observed = observed_state(conn)
        if observed["sealed"] and observed["ceiling"] is not None:
            store.record_seal(
                ceiling=observed["ceiling"],
                tail=observed["tail"],
                site=site,
                source="startup-adopt",
            )
            adopted_seal = True
    return {
        "adopted_releases": adopted_releases,
        "adopted_seal": adopted_seal,
    }


def reconcile(conn, store: EvidenceStore, *, site: str) -> dict:
    """Compare journal with database and describe any restore damage."""
    state = store.state()
    db_serials = _db_serials(conn)
    confirmed = set(state.releases)
    missing = sorted(confirmed - db_serials)
    unconfirmed = sorted(db_serials - confirmed)
    observed = observed_state(conn)

    expected_seal = None
    seal_missing = False
    if state.seal is not None:
        expected_seal = {
            "ceiling": int(state.seal["ceiling"]),
            "tail": normalize_tail(state.seal.get("tail")),
            "source": state.seal.get("source"),
            "at": state.seal.get("at"),
        }
        if not observed["sealed"]:
            seal_missing = True
        elif observed["ceiling"] != expected_seal["ceiling"]:
            seal_missing = True
        elif observed["tail"] != expected_seal["tail"]:
            seal_missing = True

    reasons: list[str] = []
    if missing:
        reasons.append("confirmed_serials_missing")
    if seal_missing:
        reasons.append("seal_result_missing")
    if state.corrupt:
        reasons.append("evidence_corrupt")
    if state.conflicts:
        reasons.append("evidence_conflict")

    ok = not reasons
    restored = bool(missing or seal_missing)
    return {
        "active": True,
        "site": site,
        "checked_at": _now(),
        "ok": ok,
        "restored_older_backup": restored,
        "issuing_paused": not ok,
        "missing_confirmed": missing,
        "missing_confirmed_count": len(missing),
        "unconfirmed_in_db_count": len(unconfirmed),
        "seal": {
            "expected": expected_seal,
            "observed": observed,
            "missing": seal_missing,
        },
        "reasons": reasons,
        "evidence": store.summary(),
    }


def require_ok(conn, store: EvidenceStore, *, site: str, action: str) -> None:
    """Raise ``RestorePending`` when legacy mutations must stay paused."""
    snapshot = reconcile(conn, store, site=site)
    if snapshot["ok"]:
        return
    missing = snapshot["missing_confirmed"]
    shown = ", ".join(str(s) for s in missing[:10])
    extra = "" if len(missing) <= 10 else f" (+{len(missing) - 10} more)"
    message = (
        f"legacy numbering is paused because the database is older than the "
        f"confirmed evidence ({', '.join(snapshot['reasons'])}); "
        f"restore a backup that contains every confirmed result, then restart. "
        f"missing confirmed serials: [{shown}{extra}]"
    )
    if not missing:
        message = (
            "legacy numbering is paused because the sealed result recorded in the "
            f"evidence journal is missing from the database ({', '.join(snapshot['reasons'])}); "
            "restore a backup that contains the sealed result, then restart"
        )
    raise RestorePending(f"cannot {action}: {message}", snapshot)


def record_seal_evidence(store: EvidenceStore, *, ceiling: int, tail, site: str,
                         source: str = "seal") -> dict:
    try:
        return store.record_seal(ceiling=ceiling, tail=tail, site=site, source=source)
    except Exception as exc:  # noqa: BLE001 - any journal failure must fail closed
        raise EvidenceWriteFailed(
            f"seal committed but the evidence journal could not be written: {exc}; "
            "retry the operation (it is idempotent)"
        ) from exc


def record_release_evidence(store: EvidenceStore, *, serial: int, site: str,
                            title: str | None, client_ref: str | None,
                            source: str = "publish") -> dict:
    try:
        return store.record_release(
            serial, site=site, title=title, client_ref=client_ref, source=source
        )
    except Exception as exc:  # noqa: BLE001
        raise EvidenceWriteFailed(
            f"serial {serial} is committed but the evidence journal could not be "
            f"written: {exc}; retry with the same Idempotency-Key"
        ) from exc


def record_handover_evidence(store: EvidenceStore, *, tail, ceiling: int | None,
                             site: str, peer: str | None, source: str) -> dict | None:
    try:
        return store.record_handover(
            tail=tail, ceiling=ceiling, site=site, peer=peer, source=source
        )
    except Exception as exc:  # noqa: BLE001
        raise EvidenceWriteFailed(
            f"hand-over result could not be written to the evidence journal: {exc}; "
            "retry the hand-over"
        ) from exc


def resolve_evidence_dir(*, site: str, database_url: str) -> str:
    """Where the legacy journal lives when ``EVIDENCE_DIR`` is not configured.

    Keyed by the database URL so unrelated databases never share a journal.
    Real deployments set ``EVIDENCE_DIR`` to a mounted volume (see compose).
    """
    digest = hashlib.sha1(database_url.encode("utf-8")).hexdigest()[:12]
    return str(Path.cwd() / DEFAULT_EVIDENCE_DIRNAME / f"{site}-{digest}")
