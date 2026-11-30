"""FastAPI application for one site.

One process per site.  All numbering bookkeeping lives in that site's
PostgreSQL, so either instance can be killed and restarted freely
(``docker compose restart old`` / ``kill -9`` + start again).  In addition the
legacy/control site keeps a small durable *evidence journal* in its own data
volume (``EVIDENCE_DIR``, see app/evidence.py).  It is independent of the
PostgreSQL backup and lets the site notice when the database was restored to an
older point in time and confirmed results are missing; while that holds the
site pauses issuing and sealing (``/api/status`` reports the gap).

Role selection: ``ROLE=old`` makes this instance the legacy/control site that
owns the reserved prefix; ``ROLE=new`` makes it the receiving site.  The ``/docs``
UI exposes the same operations regardless of role; operations that are invalid
for the role are rejected with a clear 409.

The app factory ``create_app`` takes its database engine and peer URL as
arguments so the test-suite can spin up several fully independent pairs inside
one process.
"""
from __future__ import annotations

import os
import time
from contextlib import asynccontextmanager

import httpx
from fastapi import Body, FastAPI, HTTPException, Query, Request
from fastapi.responses import HTMLResponse, JSONResponse
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.exc import OperationalError

from . import db, numbering, protection
from .evidence import EvidenceStore
from .ui import render_docs
from .numbering import Conflict, NumberingError, PeerUnavailable

MAX_ATTEMPTS = 6


class CreateRelease(BaseModel):
    title: str = Field(min_length=1, max_length=200)
    client_ref: str | None = Field(default=None, max_length=128)


class ConfigureRange(BaseModel):
    lo: int
    hi: int
    reserve: int = Field(ge=0)


def _client_ref(request: Request, body_ref: str | None) -> str | None:
    return body_ref or request.headers.get("Idempotency-Key")


def _retry(fn, *args, **kwargs):
    """Run a mutation, retrying serialization failures and transient DB loss."""
    last: Exception | None = None
    for attempt in range(MAX_ATTEMPTS):
        try:
            return fn(*args, **kwargs)
        except (OperationalError,) as exc:
            last = exc
            time.sleep(min(0.05 * 2**attempt, 1.0))
        except Exception as exc:  # serialization failures surface as DBAPIError
            if db.is_retryable(exc):
                last = exc
                time.sleep(min(0.02 * 2**attempt, 0.5))
                continue
            raise
    assert last is not None
    raise last


def create_app(
    *,
    role: str,
    engine=None,
    peer_url: str | None = None,
    site_name: str | None = None,
    peer_name: str | None = "peer",
    evidence_dir: str | None = None,
) -> FastAPI:
    if role not in ("old", "new"):
        raise ValueError("role must be 'old' or 'new'")
    site = site_name or role
    control = role == "old"
    eng = engine or db.make_engine()
    peer = peer_url or os.environ.get("PEER_BASE_URL")

    # The legacy/control site keeps a durable evidence journal outside
    # PostgreSQL so that confirmed results survive a database restore.  The
    # new site has no such journal (it is append-only and never restores the
    # legacy database).
    store = None
    evidence_problem: str | None = None
    if control:
        directory = (
            evidence_dir
            or os.environ.get("EVIDENCE_DIR")
            or protection.resolve_evidence_dir(
                site=site, database_url=str(eng.url)
            )
        )
        try:
            store = EvidenceStore(directory)
        except Exception as exc:  # noqa: BLE001 - fail closed, surface in /api/status
            evidence_problem = str(exc)

    def reconcile(conn) -> dict | None:
        if store is None:
            return None
        return protection.reconcile(conn, store, site=site)

    def ensure_not_paused(conn, action: str) -> None:
        if store is None:
            if evidence_problem is not None:
                raise protection.EvidenceWriteFailed(
                    f"evidence journal unavailable ({evidence_problem}); "
                    f"refusing to {action}"
                )
            return
        protection.require_ok(conn, store, site=site, action=action)

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        # Schema bootstrap is done on startup (not at import) so that building
        # the app is side-effect free and works even if PostgreSQL is briefly
        # unavailable; init_schema itself retries for ~45s.
        #
        # After the schema is in place the legacy site reconciles its evidence
        # journal with the database.  The bootstrap adopts committed results
        # that were never announced (crash between COMMIT and journal append);
        # reconciliation then decides whether an older backup was restored.
        import anyio

        await anyio.to_thread.run_sync(db.init_schema, eng)
        if store is not None:
            def _startup() -> None:
                with db.mutation_tx(eng) as conn:
                    numbering._lock(conn)
                    protection.bootstrap(conn, store, site=site)

            await anyio.to_thread.run_sync(_startup)
        yield
        eng.dispose()

    app = FastAPI(
        lifespan=lifespan,
        title=f"GSNS serial numbering - {'legacy/old' if control else 'new'} site",
        description=(
            "Cross-datacenter release numbering with a reserved legacy prefix "
            "and a releasable tail. Open /docs for the operator panel; the raw "
            "OpenAPI schema is at /openapi.json and the interactive Swagger UI "
            "at /swagger."
        ),
        docs_url="/swagger",
        redoc_url=None,
        version="1.0.0",
    )
    app.state.engine = eng
    app.state.role = role

    @app.get("/docs", include_in_schema=False, response_class=HTMLResponse)
    def docs():
        """Operator panel (same origin as the API, works fully offline)."""
        return render_docs(site=site, role=role, peer=peer)

    @app.get("/", include_in_schema=False)
    def root():
        return HTMLResponse(
            '<meta http-equiv="refresh" content="0; url=/docs">'
            '<a href="/docs">/docs</a>'
        )

    @app.middleware("http")
    async def attach_request_id(request: Request, call_next):
        import uuid

        request.state.request_id = request.headers.get("X-Request-Id") or uuid.uuid4().hex
        response = await call_next(request)
        response.headers["X-Request-Id"] = request.state.request_id
        return response

    # ---- helpers ---------------------------------------------------------
    def run_mutation(fn):
        return _retry(lambda: _with_tx(fn))

    def _with_tx(fn):
        with db.mutation_tx(eng) as conn:
            numbering._lock(conn)
            return fn(conn)

    def peer_call(method: str, path: str, payload=None, timeout=3.0):
        if not peer:
            raise PeerUnavailable("PEER_BASE_URL is not configured")
        try:
            with httpx.Client(base_url=peer, timeout=timeout) as client:
                r = client.request(method, path, json=payload)
        except httpx.HTTPError as exc:
            raise PeerUnavailable(f"peer {peer} unreachable: {exc}") from exc
        try:
            data = r.json()
        except ValueError:
            data = {"detail": r.text}
        if r.status_code >= 400:
            detail = data.get("detail") if isinstance(data, dict) else data
            if isinstance(detail, dict) and detail.get("code") == "peer_unavailable":
                raise PeerUnavailable(detail.get("message", "peer unavailable"))
            raise Conflict(f"peer returned {r.status_code}: {detail}")
        return data

    # ---- error handling --------------------------------------------------
    @app.exception_handler(NumberingError)
    async def numbering_error(_request: Request, exc: NumberingError):
        return JSONResponse(
            status_code=getattr(exc, "http_status", 409),
            content={"detail": {"code": getattr(exc, "code", "error"), "message": str(exc)}},
        )

    @app.exception_handler(OperationalError)
    async def db_error(_request: Request, exc: OperationalError):
        return JSONResponse(
            status_code=503,
            content={"detail": {"code": "database_unavailable", "message": str(exc.orig)}},
        )

    # ---- endpoints -------------------------------------------------------
    @app.get("/healthz", summary="Liveness/readiness (also checks the database)")
    def healthz():
        try:
            with db.read_tx(eng) as conn:
                conn.execute(text("SELECT 1"))
        except Exception as exc:  # noqa: BLE001
            return JSONResponse(status_code=503, content={"ok": False, "error": str(exc)})
        return {"ok": True, "site": site, "role": role}

    @app.get("/api/config", summary="Current numbering configuration")
    def get_config():
        with db.read_tx(eng) as conn:
            cfg = numbering.load_config(conn)
            return {"site": site, "role": role, "config": cfg.as_dict() if cfg else None}

    @app.post("/api/config", summary="Set the total range and the legacy reserve")
    def set_config(body: ConfigureRange):
        def apply(conn):
            if control:
                # Re-configuring on top of a database that lost confirmed
                # results would rewrite the very state the evidence journal is
                # checking; stay paused until a matching backup is restored.
                ensure_not_paused(conn, "reconfigure the range")
            return numbering.configure(conn, body.lo, body.hi, body.reserve, site=site)

        result = run_mutation(apply)
        return {"site": site, **result}

    @app.get("/api/status", summary="Live counters, next number and hand-over state")
    def get_status():
        with db.read_tx(eng) as conn:
            body = numbering.status(conn, site=site, control=control)
            snapshot = reconcile(conn)
            if control:
                body["protection"] = snapshot or {
                    "active": False,
                    "ok": False,
                    "issuing_paused": True,
                    "reasons": ["evidence_unavailable"],
                    "error": evidence_problem,
                    "missing_confirmed": [],
                    "missing_confirmed_count": 0,
                }
                # Explicit top-level flag so operators/alerts do not have to
                # infer the pause from the protection block.
                body["issuing_paused"] = snapshot is None or not snapshot["ok"]
            return body

    @app.post("/api/releases", status_code=201, summary="Publish a sample release (allocate a serial)")
    def create_release(request: Request, body: CreateRelease):
        ref = _client_ref(request, body.client_ref)
        if ref is None:
            # No explicit idempotency key: generate one per request so that a
            # *server-side* retry after a transient serialization failure can
            # never allocate two numbers for one request.  A client that
            # retries its own HTTP call should send its own key.
            ref = f"auto:{request.state.request_id}"

        def allocate(conn):
            if control:
                # Pausing is checked in the same transaction/lock as the
                # allocation, so a restored database can never slip a new
                # serial in between the check and the insert.
                ensure_not_paused(conn, "issue a new legacy serial")
            result = numbering.publish(
                conn,
                numbering.require_config(conn),
                site=site,
                title=body.title,
                client_ref=ref,
                control=control,
            )
            return result

        result = run_mutation(allocate)
        if control:
            # run_mutation has committed.  The evidence append is deliberately
            # outside that transaction: it must not be rolled back with it.
            # Written before the response, so any serial the caller has seen
            # survives a later database restore.  Idempotent by serial.
            protection.record_release_evidence(
                store,
                serial=result["serial"],
                site=site,
                title=body.title,
                client_ref=ref,
            )
        return {"site": site, **result}

    @app.get("/api/releases", summary="List published records (newest first)")
    def list_releases(limit: int = Query(default=50, ge=1, le=500)):
        with db.read_tx(eng) as conn:
            return {"site": site, "releases": db.list_releases(conn, limit=limit)}

    @app.get("/api/releases/{serial}", summary="Look up one published serial")
    def get_release(serial: int):
        with db.read_tx(eng) as conn:
            row = db.get_release(conn, serial)
            if row is None:
                if control and store is not None:
                    # A confirmed serial that the database no longer carries is
                    # a backup-restore gap, not an unknown number: say so.
                    snapshot = reconcile(conn)
                    if snapshot and serial in snapshot["missing_confirmed"]:
                        return JSONResponse(
                            status_code=409,
                            content={
                                "detail": {
                                    "code": "pending_restore",
                                    "message": (
                                        f"serial {serial} was confirmed but is missing "
                                        "from the current database; it is awaiting "
                                        "restore from a backup that contains it. "
                                        "It must not be re-issued."
                                    ),
                                },
                                "site": site,
                                "serial": serial,
                                "status": "pending_restore",
                            },
                        )
                raise HTTPException(status_code=404, detail={"code": "not_found", "message": f"serial {serial} not found"})
            return {"site": site, **row}

    @app.get("/api/events", summary="Journal of numbering/hand-over events")
    def get_events(limit: int = Query(default=50, ge=1, le=500)):
        with db.read_tx(eng) as conn:
            return {"site": site, "events": db.list_events(conn, limit=limit)}

    @app.get(
        "/api/evidence",
        summary="[old] Durable evidence journal (independent of the PostgreSQL backup)",
    )
    def get_evidence(limit: int = Query(default=500, ge=1, le=10000)):
        if store is None:
            return {
                "site": site,
                "active": False,
                "reason": evidence_problem
                or ("the new/receiving site has no restore-protection journal"),
            }
        body = store.summary(limit=limit)
        with db.read_tx(eng) as conn:
            snapshot = protection.reconcile(conn, store, site=site)
        body.update(site=site, protection=snapshot)
        return body

    def _seal_critical(conn) -> numbering.SealResult:
        """Seal inside the mutation transaction (pause check under the lock)."""
        ensure_not_paused(conn, "seal the legacy range")
        return numbering.seal_legacy(
            conn, numbering.require_config(conn), site=site, control=control
        )

    def seal_once() -> dict:
        """Seal and journal the result before it is announced anywhere.

        The journal append happens *after* the database transaction commits and
        *before* this function returns (so before any HTTP response or peer
        call).  A crash in that tiny window leaves a seal that was never
        announced; the next startup's bootstrap adopts it from the database, so
        no false "missing seal" is reported and an un-restored database simply
        resumes.
        """
        result = run_mutation(_seal_critical)
        if control:
            protection.record_seal_evidence(
                store,
                ceiling=result.ceiling,
                tail=result.tail,
                site=site,
                source="seal",
            )
        return {
            "site": site,
            "sealed": True,
            "already": result.already,
            "ceiling": result.ceiling,
            "tail": result.tail,
        }

    @app.post("/api/seal", summary="[old] Seal the legacy prefix at committed data and free the tail")
    def seal():
        return seal_once()

    @app.put("/internal/tail", summary="[internal] New site accepts a handed-over tail (idempotent)")
    def internal_accept_tail(payload: dict = Body(...)):
        result = run_mutation(
            lambda conn: numbering.apply_tail(
                conn, numbering.require_config(conn), payload, site=site, control=control
            )
        )
        return {"site": site, **result}

    @app.put("/internal/sealed", summary="[internal] New site records that the legacy site is sealed")
    def internal_sealed(payload: dict | None = Body(default=None)):
        result = run_mutation(
            lambda conn: numbering.record_peer_sealed(conn, payload, site=site, control=control)
        )
        return {"site": site, **result}

    @app.post("/internal/ack", summary="[internal] Old site records the peer's acknowledgement")
    def internal_ack(payload: dict = Body(...)):
        result = run_mutation(
            lambda conn: numbering.record_ack(conn, payload, site=site, control=control)
        )
        return {"site": site, **result}

    @app.post(
        "/api/handover",
        summary="Seal here, deliver the tail to the peer, record the acknowledgement (retryable)",
    )
    def handover():
        """Full hand-over, safe to retry from either side after a crash/restart.

        Steps, each idempotent on its own:

        1. Old site seals its prefix (``POST /api/seal``).
        2. Old site ``PUT``s the tail to the new site, which validates and
           records it.
        3. New site echoes a signed-off summary; the old site stores it.

        If the peer is down in step 2 the seal result is still committed and
        the call returns 503 with the pending tail, so the operator can simply
        retry ``/api/handover`` (or ``/api/handover/retry`` on the new site)
        after the link is back.  The numbers do not move in the meantime.
        """
        if not control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "hand-over is driven from the old/legacy site"},
            )
        seal_result = seal_once()
        tail = seal_result["tail"]
        ceiling = seal_result["ceiling"]
        cfg = None
        with db.read_tx(eng) as conn:
            cfg = numbering.load_config(conn)
        cfg_payload = cfg.as_dict() if cfg else None
        if tail is None:
            # No unused number remains in the prefix, but the peer should
            # still learn that the legacy site is sealed.  The seal result is
            # journaled independently of the DB before it is announced.
            notice = {"sealed": True, "ceiling": ceiling,
                      "tail": None, "config": cfg_payload}
            try:
                peer_call("PUT", "/internal/sealed", notice)
                run_mutation(
                    lambda conn: numbering.record_notice_delivered(
                        conn, site=site, control=control
                    )
                )
                protection.record_handover_evidence(
                    store, tail=None, ceiling=ceiling, site=site,
                    peer=peer_name, source="seal_notice",
                )
            except PeerUnavailable as exc:
                raise HTTPException(
                    status_code=503,
                    detail={
                        "code": "handover_pending",
                        "message": f"legacy range is sealed at {ceiling}; "
                                   f"there is no tail, but the seal notice was not "
                                   f"delivered yet: {exc}",
                        "sealed": True,
                        "ceiling": ceiling,
                        "tail": None,
                    },
                )
            return {
                "site": site,
                "sealed": True,
                "ceiling": ceiling,
                "tail": None,
                "delivered": True,
                "message": "nothing to hand over; every reserved number was used",
            }
        delivery = {**tail, "config": cfg_payload}
        try:
            peer_result = peer_call("PUT", "/internal/tail", delivery)
        except PeerUnavailable as exc:
            raise HTTPException(
                status_code=503,
                detail={
                    "code": "handover_pending",
                    "message": f"legacy range is sealed at {ceiling}; "
                               f"tail {tail['lo']}..{tail['hi']} is not delivered yet: {exc}",
                    "sealed": True,
                    "ceiling": ceiling,
                    "tail": tail,
                },
            )
        protection.record_handover_evidence(
            store, tail=tail, ceiling=ceiling, site=site,
            peer=peer_result.get("site", peer_name), source="handover",
        )
        ack = {
            "lo": tail["lo"],
            "hi": tail["hi"],
            "ceiling": tail["ceiling"],
            "accepted_by": peer_result.get("site", peer_name),
        }
        run_mutation(lambda conn: numbering.record_ack(conn, ack, site=site, control=control))
        return {
            "site": site,
            "sealed": True,
            "ceiling": ceiling,
            "tail": tail,
            "delivered": True,
            "peer": peer_result,
        }

    @app.post(
        "/api/handover/retry",
        summary="[new] Ask the old site to (re)deliver the hand-over; usable after either side restarts",
    )
    def handover_retry():
        """Pull-based retry, callable from the receiving site.

        The old site exposes its current tail via ``GET /internal/tail``; this
        endpoint fetches it with ``?finalize=1`` which performs the seal +
        delivery on the old side and returns the tail, then lets this site
        verify/accept it (a no-op if already accepted).
        """
        if control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "retry is pulled from the new site; use /api/handover on the old site"},
            )
        data = peer_call("POST", "/internal/handover", {"finalize": True})
        if not data.get("sealed"):
            return {"site": site, "sealed": False, "tail": None, "message": "peer has not sealed yet"}
        tail = data.get("tail")
        if tail is None:
            notice = {"sealed": True, "ceiling": data.get("ceiling"),
                      "tail": None, "config": data.get("config")}
            run_mutation(
                lambda conn: numbering.record_peer_sealed(conn, notice, site=site, control=control)
            )
            return {"site": site, "sealed": True, "tail": None, "message": "nothing to hand over"}
        accepted = run_mutation(
            lambda conn: numbering.apply_tail(
                conn, numbering.require_config(conn), tail, site=site, control=control
            )
        )
        return {"site": site, "sealed": True, "tail": tail, "accepted": accepted}

    @app.post(
        "/internal/handover",
        summary="[internal] Old site materialises seal+tail for the new site's pull-retry",
    )
    def internal_handover(_payload: dict | None = Body(default=None)):
        if not control:
            raise HTTPException(
                status_code=409,
                detail={"code": "wrong_role", "message": "only the old site seals"},
            )
        seal_result = seal_once()
        cfg = None
        with db.read_tx(eng) as conn:
            cfg = numbering.load_config(conn)
        return {
            "site": site,
            "sealed": True,
            "ceiling": seal_result["ceiling"],
            "tail": seal_result["tail"],
            "config": cfg.as_dict() if cfg else None,
        }

    return app


# Module-level app for ``uvicorn app.instance_app:app`` / docker compose.
ROLE = os.environ.get("ROLE", "old")
SITE_NAME = os.environ.get("SITE_NAME", ROLE)
PEER_BASE_URL = os.environ.get("PEER_BASE_URL")
app = create_app(role=ROLE, peer_url=PEER_BASE_URL, site_name=SITE_NAME)
