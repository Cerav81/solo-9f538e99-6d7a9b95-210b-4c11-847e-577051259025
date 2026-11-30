"""Restore-protection tests: a legacy database restored to an older backup.

These exercise the real failure the feature exists for.  The database is rolled
back to a snapshot (a physical copy of the PostgreSQL data directory, taken with
the cluster stopped) while the app's evidence volume is kept; newly issued rows
then disappear from PostgreSQL but remain in the independent journal.

The harness points the legacy site's evidence directory outside the PostgreSQL
data directory (as in production); snapshots copy both, so ``_restore_pg_only``
is exactly "restore the database from an older backup, keep the app volume",
and ``_restore_pg_and_evidence`` is "restore a full, consistent backup".
"""
from __future__ import annotations

import shutil
from pathlib import Path

import pytest

from tests.harness import Lab

LO, HI, RESERVE = 1000, 1099, 50
RESERVE_END = LO + RESERVE - 1
FOREIGN_LO = RESERVE_END + 1


@pytest.fixture(scope="module")
def lab():
    lab = Lab().start()
    try:
        yield lab
    finally:
        lab.stop()


def _evidence_store(lab) -> Path:
    return Path(lab.old.evidence_dir)


def _snapshot_pg(lab, label: str) -> Path:
    """File-level snapshot of the legacy cluster, including the evidence dir."""
    snap = lab.base / f"snap-{label}"
    lab.old.stop()
    lab.pg_old.stop("fast")
    shutil.copytree(lab.pg_old.dir, snap / "pg")
    shutil.copytree(_evidence_store(lab), snap / "evidence", dirs_exist_ok=True)
    lab.pg_old.start()
    lab.old.start()
    return snap


def _restore_pg_only(lab, snap: Path) -> None:
    """Roll the database back to the snapshot; keep the current evidence dir.

    This is the dangerous case: PostgreSQL is an older backup, the durable
    evidence journal outside it is intact and *newer*.
    """
    lab.old.stop()
    lab.pg_old.stop("fast")
    shutil.rmtree(lab.pg_old.dir)
    shutil.copytree(snap / "pg", lab.pg_old.dir)
    lab.pg_old.start()
    lab.old.start()


def _restore_pg_and_evidence(lab, snap: Path) -> None:
    """Restore the database together with the journal from the same snapshot."""
    lab.old.stop()
    lab.pg_old.stop("fast")
    shutil.rmtree(lab.pg_old.dir)
    shutil.copytree(snap / "pg", lab.pg_old.dir)
    shutil.rmtree(_evidence_store(lab), ignore_errors=True)
    shutil.copytree(snap / "evidence", _evidence_store(lab))
    lab.pg_old.start()
    lab.old.start()


def _clean(lab):
    from sqlalchemy import create_engine, text

    for site in (lab.old, lab.new):
        pg = lab.pg_old if site is lab.old else lab.pg_new
        site.stop()
        if site.evidence_dir:
            shutil.rmtree(site.evidence_dir, ignore_errors=True)
        e = create_engine(pg.url())
        with e.begin() as c:
            c.execute(text("DROP SCHEMA public CASCADE; CREATE SCHEMA public;"))
        e.dispose()
        site.start()
        with site.client() as c:
            assert c.post("/api/config", json={"lo": LO, "hi": HI, "reserve": RESERVE}).status_code == 200


def publish(site, title):
    with site.client() as c:
        return c.post("/api/releases", json={"title": title})


def status(site):
    with site.client() as c:
        return c.get("/api/status").json()


def test_older_backup_pauses_issuing_and_reports_missing_serials(lab):
    _clean(lab)
    got = [publish(lab.old, f"o{i}").json()["serial"] for i in range(3)]
    assert got == [LO, LO + 1, LO + 2]
    snap = _snapshot_pg(lab, "before-later-work")

    later = [publish(lab.old, f"later-{i}").json()["serial"] for i in range(2)]
    assert later == [LO + 3, LO + 4]
    seal = lab.old.client().post("/api/seal").json()
    assert seal["ceiling"] == LO + 4

    # The backup predates 1003, 1004 and the seal; the journal knows all three.
    _restore_pg_only(lab, snap)

    st = status(lab.old)
    assert st["protection"]["ok"] is False
    assert st["protection"]["restored_older_backup"] is True
    assert st["protection"]["missing_confirmed"] == [LO + 3, LO + 4]
    assert st["protection"]["seal"]["missing"] is True
    assert st["protection"]["issuing_paused"] is True
    assert st["issuing_paused"] is True
    assert st["sealed"] is False  # database lost the seal

    # No new number, no seal, no hand-over while paused.
    r = publish(lab.old, "must-not-issue")
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "restore_pending"
    with lab.old.client() as c:
        assert c.post("/api/seal").status_code == 409
        assert c.post("/api/handover").status_code == 409
        assert c.post("/api/config", json={"lo": LO, "hi": HI, "reserve": RESERVE}).status_code == 409
    assert status(lab.old)["count"] == 3  # nothing was silently re-issued

    # Querying a confirmed-but-missing serial says it is awaiting restore.
    with lab.old.client() as c:
        r = c.get(f"/api/releases/{LO + 4}")
    assert r.status_code == 409
    assert r.json()["detail"]["code"] == "pending_restore"
    assert r.json()["status"] == "pending_restore"
    # A serial that was never confirmed is still a plain 404.
    with lab.old.client() as c:
        assert c.get(f"/api/releases/{LO + 30}").status_code == 404

    # The new site is unaffected and keeps issuing its segment-external numbers.
    assert publish(lab.new, "new-unaffected").json()["serial"] == FOREIGN_LO


def test_restoring_backup_with_all_confirmed_results_resumes(lab):
    _clean(lab)
    for i in range(3):
        assert publish(lab.old, f"o{i}").json()["serial"] == LO + i
    snap = _snapshot_pg(lab, "full")
    assert publish(lab.old, "later").json()["serial"] == LO + 3
    _restore_pg_only(lab, snap)  # 1003 disappears, seal never happened

    st = status(lab.old)
    assert st["protection"]["missing_confirmed"] == [LO + 3]
    assert publish(lab.old, "blocked").status_code == 409

    # Operator restores a backup that contains every confirmed result: both the
    # database and the journal of that moment.
    _restore_pg_and_evidence(lab, snap)
    st = status(lab.old)
    assert st["protection"]["ok"] is True
    assert st["issuing_paused"] is False
    # It resumes by the ordinary rules: next number is above committed data,
    # 1003 is not re-issued.
    assert publish(lab.old, "resumed").json()["serial"] == LO + 3
    with lab.old.client() as c:
        done = c.post("/api/handover")
    assert done.status_code == 200, done.text
    assert done.json()["tail"]["lo"] == LO + 4


def test_lost_seal_result_pauses_seal_and_handover_even_if_serials_present(lab):
    """The seal outcome alone can be missing: the DB is at/after every
    confirmed serial but no longer sealed.  Hand-over uses that result, so it
    must pause too."""
    _clean(lab)
    assert publish(lab.old, "o0").json()["serial"] == LO
    snap = _snapshot_pg(lab, "pre-seal")
    with lab.old.client() as c:
        assert c.post("/api/seal").json()["ceiling"] == LO
    _restore_pg_only(lab, snap)  # serial 1000 is back, seal is gone

    st = status(lab.old)
    assert st["protection"]["missing_confirmed"] == []
    assert st["protection"]["seal"]["missing"] is True
    assert st["protection"]["reasons"] == ["seal_result_missing"]
    with lab.old.client() as c:
        r = c.post("/api/handover")
    assert r.status_code == 409 and r.json()["detail"]["code"] == "restore_pending"
    assert publish(lab.old, "blocked").status_code == 409

    # Restoring the sealed snapshot restores normal operation.
    _restore_pg_and_evidence(lab, snap)
    with lab.old.client() as c:
        assert c.post("/api/seal").json()["ceiling"] == LO
    assert publish(lab.old, "blocked-after-seal").status_code == 409  # sealed = stopped
    assert status(lab.old)["protection"]["ok"] is True


def test_handed_tail_is_durable_evidence_and_pauses_when_missing(lab):
    """Seal + hand-over announced to the new site; after an older restore the
    legacy site must not issue from the prefix nor re-hand-over a different
    tail, and the missing tail is reported."""
    _clean(lab)
    assert publish(lab.old, "o0").json()["serial"] == LO
    snap = _snapshot_pg(lab, "pre-handover")
    with lab.old.client() as c:
        assert c.post("/api/handover").status_code == 200
    ev = lab.old.client().get("/api/evidence").json()
    assert ev["seal"]["tail"]["lo"] == LO + 1
    assert any(h["source"] == "handover" for h in ev["handovers"])

    _restore_pg_only(lab, snap)
    st = status(lab.old)
    assert st["protection"]["seal"]["missing"] is True
    assert st["protection"]["issuing_paused"] is True
    with lab.old.client() as c:
        assert c.post("/api/handover").status_code == 409
    # The new site keeps its tail and is untouched.
    assert publish(lab.new, "n0").json()["serial"] == LO + 1

    _restore_pg_and_evidence(lab, snap)
    # Back to the pre-handover state (both sides restored consistently):
    # hand-over works again and delivers the same tail.
    with lab.old.client() as c:
        again = c.post("/api/handover")
    assert again.status_code == 200
    assert again.json()["tail"]["lo"] == LO + 1


def test_interrupted_publish_without_restore_resumes_normally(lab):
    """Crash between COMMIT and evidence append, database *not* restored.

    Simulated by issuing a row directly in the database (as a committed publish
    would leave it) and restarting the app: startup adopts it as confirmed, so
    no false gap is reported and issuing continues above it."""
    _clean(lab)
    assert publish(lab.old, "o0").json()["serial"] == LO
    lab.old.stop()
    from sqlalchemy import create_engine, text

    e = create_engine(lab.pg_old.url())
    with e.begin() as c:
        c.execute(
            text("INSERT INTO releases (serial, site, title) VALUES (:s, 'old', 'crashed')"),
            {"s": LO + 1},
        )
    e.dispose()
    lab.old.start()

    ev = lab.old.client().get("/api/evidence").json()
    assert ev["protection"]["ok"] is True
    assert ev["confirmed_release_count"] == 2
    assert ev["seal"] is None
    assert publish(lab.old, "next").json()["serial"] == LO + 2


def test_torn_trailing_evidence_line_is_repaired_not_reported(lab):
    _clean(lab)
    assert publish(lab.old, "o0").json()["serial"] == LO
    lab.old.stop()
    journal = _evidence_store(lab) / "evidence.jsonl"
    with journal.open("ab") as fh:
        fh.write(b'{"v":1,"kind":"release","serial":1001')  # torn append
    lab.old.start()
    st = status(lab.old)
    assert st["protection"]["ok"] is True
    assert st["protection"]["evidence"]["corrupt"] == []
    assert publish(lab.old, "after-torn").json()["serial"] == LO + 1


def test_damaged_journal_fails_closed(lab):
    """A journal with an unreadable middle record cannot vouch for its results;
    the site pauses rather than risk re-issuing."""
    _clean(lab)
    assert publish(lab.old, "o0").json()["serial"] == LO
    lab.old.stop()
    journal = _evidence_store(lab) / "evidence.jsonl"
    lines = journal.read_bytes().splitlines(keepends=True)
    journal.write_bytes(lines[0] + b"not-json\n")
    lab.old.start()
    st = status(lab.old)
    assert st["protection"]["ok"] is False
    assert "evidence_corrupt" in st["protection"]["reasons"]
    assert publish(lab.old, "blocked").status_code == 409
