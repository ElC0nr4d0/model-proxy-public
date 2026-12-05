"""Model-Proxy Entry Point: aiohttp-Server :1240.

Routes: /v1/chat/completions, /v1/models, /health, /metrics
Tagging: model endet auf -RESEARCH -> LOW, sonst HIGH.
"""
from __future__ import annotations

import asyncio
import hmac
import json
import logging
import os
import time

from aiohttp import web

import config
from queue_ import (ABORTED_SENTINEL, ERROR_SENTINEL, SENTINEL,
                    QueuedRequest)
from scheduler import Scheduler
from strata import StrataClient, UpstreamError

logging.basicConfig(
    level=os.environ.get("PROXY_LOG_LEVEL", "INFO").upper(),
    format="%(asctime)s %(levelname)s %(name)s: %(message)s")
log = logging.getLogger("proxy")

strata = StrataClient()
sched = Scheduler(strata)


def tag_priority(model: str) -> int:
    m = model or ""
    if m.endswith(config.CODING_SUFFIX):
        return config.CODING_PRIO
    if m.endswith(config.RESEARCH_SUFFIX):
        return config.RESEARCH_PRIO
    return config.CHAT_PRIO


# ---- Downstream-Auth ------------------------------------------------------
def _extract_token(request: web.Request) -> str:
    """Token aus 'Authorization: Bearer <t>' oder 'X-Api-Key: <t>'. """
    auth = request.headers.get("Authorization", "")
    if auth.lower().startswith("bearer "):
        return auth[7:].strip()
    return request.headers.get("X-Api-Key", "").strip()


@web.middleware
async def auth_middleware(request: web.Request, handler) -> web.StreamResponse:
    """Wenn Downstream-Tokens konfiguriert (proxy_config.json downstream_tokens
    oder PROXY_API_TOKENS): nur Requests mit einem der Tokens durchlassen
    (konstantzeit-Vergleich). Der zugeordnete Name landet im Request-Log
    (client=<name>). /health bleibt offen (Monitoring). Leere Liste = aus."""
    if not config.DOWNSTREAM_TOKENS or request.path == "/health":
        return await handler(request)
    token = _extract_token(request)
    if not token and config.DOWNSTREAM_ALLOW_EMPTY:
        # Uebergangsmodus: Client sendet keinen/leeren Token -> durchlassen
        # (FALSCHE Tokens werden trotzdem abgelehnt).
        return await handler(request)
    if token:
        for t, name in config.DOWNSTREAM_TOKENS.items():
            if hmac.compare_digest(token, t):
                request["client_name"] = name
                return await handler(request)
    log.warning("AUTH-FAIL %s %s from %s", request.method, request.path,
                request.remote)
    return web.json_response(
        {"error": {"message": "invalid or missing API token",
                   "type": "authentication_error"}}, status=401)


# ---- /v1/chat/completions ------------------------------------------------
async def chat_completions(request: web.Request) -> web.StreamResponse:
    try:
        body = await request.json()
    except Exception as exc:
        ct = request.headers.get("Content-Type", "?")
        log.warning("BAD-JSON request from %s ct=%s len=%s: %s",
                    request.remote, ct, request.headers.get("Content-Length"),
                    exc)
        return web.json_response(
            {"error": {"message": "invalid JSON body"}}, status=400)

    model = body.get("model", "")
    prio = tag_priority(model)
    # Client-Prioritaet (Config) ueberstimmt die Suffix-Regel.
    _cp = config.CLIENT_PRIORITIES.get(request.get("client_name", ""))
    if _cp is not None:
        prio = _cp
    stream = bool(body.get("stream", False))
    req = QueuedRequest(priority=prio, body=body, stream=stream,
                        client=request.get("client_name", ""))
    # Kontext-Laengen-Pruefung (Nov 2026): geschaetzte Prompt-Tokens einmalig
    # beim Enqueue berechnen. Faktor pro Prio: CODING/RESEARCH sind
    # code-lastig (~2,5 Zeichen/Token, gemessen: Swift-400er laufen bei
    # CODING-Prompts trotz est_durch_3 <= 131072 durch), CHAT ist Text
    # (~4-5 Zeichen/Token). Konservativ = NIEDRIGER Faktor (mehr geschaetzte
    # Tokens -> frueher gefiltert). Der Scheduler nutzt req.est_tokens, um
    # Upstreams mit zu kleinem max_context (Config) zu ueberspringen statt
    # sie 400/PROVIDER-ERR produzieren zu lassen. ~0.05-0.5 µs, kein Parse.
    try:
        _ser = body.get("messages")
        if isinstance(_ser, list):
            _n = sum(len(str(m.get("content", ""))) for m in _ser
                     if isinstance(m, dict))
            _div = 4 if prio == config.CHAT_PRIO else 2
            req.est_tokens = max(0, _n // _div)
        # Body-Bytes sind beim JSON-Dict nicht mehr direkt verfuegbar; die
        # Content-Zeichen-Messung ist die robuste Naeherung in derselben
        # Groessenordnung (CODING 350k Zeichen => ~175k est > 131072 = Swift-Limit).
    except Exception:
        req.est_tokens = 0
    # Fail-Fast (Nov 2026): kein aktiver Upstream hat ein max_context, das
    # die geschaetzte Prompt-Laenge traegt -> sofort 400 zurueck, statt den
    # Request in die Queue zu haengen (dort wuerde er mangels passendem
    # Upstream nie starten und nach Timeout als DROPPED enden).
    if req.est_tokens and req.est_tokens > 0:
        _capable = [
            u for u in config.UPSTREAMS
            if u.active and (u.max_context == 0 or u.max_context >= req.est_tokens)
        ]
        if not _capable:
            log.warning("CTX-REJECT seq=%s est_tokens=%d: kein Upstream mit "
                        "ausreichendem max_context (Config)", req.seq,
                        req.est_tokens)
            _err = {"error": {
                "message": ("prompt too long for all configured upstreams "
                            f"(est. {req.est_tokens} tokens); max_context "
                            "bereits vergeben / zu klein"),
                "type": "invalid_request_error"}}
            if stream:
                _sse = web.StreamResponse(status=200, headers={
                    "Content-Type": "text/event-stream",
                    "Cache-Control": "no-cache",
                    "X-Accel-Buffering": "no"})
                await _sse.prepare(request)
                await _sse.write(b'data: ' + json.dumps(_err).encode("utf-8")
                                 + b'\n\ndata: [DONE]\n\n')
                return _sse
            return web.json_response(_err, status=400)
    if not stream:
        req.completed = asyncio.get_running_loop().create_future()
    sched.submit(req)

    if stream:
        return await _stream_response(request, req)
    return await _json_response(request, req)


async def _stream_response(request: web.Request,
                           req: QueuedRequest) -> web.StreamResponse:
    resp = web.StreamResponse(status=200, headers={
        "Content-Type": "text/event-stream",
        "Cache-Control": "no-cache",
        "X-Accel-Buffering": "no",
    })
    await resp.prepare(request)
    hold_start = time.monotonic()
    gate_open = req.gate.is_set()
    try:
        while True:
            if not gate_open:
                # HOLDING: warte auf Gate, halte Client mit SSE-Kommentar offen
                try:
                    await asyncio.wait_for(req.gate.wait(),
                                           timeout=config.CLIENT_HEARTBEAT_S)
                except asyncio.TimeoutError:
                    # Harte Hold-Obergrenze: 24h (Default). Ein Request, der so
                    # lange in der Queue haengt, kommt mit hoher
                    # Wahrscheinlichkeit zwischendurch an einen Slot (CHAT-
                    # Intervalle von 30-60 min); erst danach wird er zum
                    # Wiederholen abgebrochen, damit keine Zombie-Verbindungen
                    # ewig offen bleiben (Nutzermodell 2026-10-23). Bis dahin
                    # haelt der Proxy die Verbindung per Keepalive offen.
                    if time.monotonic() - hold_start > config.MAX_CLIENT_HOLD_S:
                        payload = {"error": {
                            "message": "proxy hold limit reached; request "
                                       "still queued, retry later",
                            "type": "proxy_hold_timeout"}}
                        await resp.write(
                            b"data: " + json.dumps(payload).encode() + b"\n\n"
                            b"data: [DONE]\n\n")
                        sched.client_gone(req)
                        return resp
                    await resp.write(b": ping\n\n")
                    continue
                gate_open = True
                log.info("GATE-OPEN seq=%s nach %.1fs Hold",
                         req.seq, time.monotonic() - hold_start)
            # RUNNING/durchreichen: Chunks 1:1 weiterleiten
            item = await req.chunks.get()
            if item is SENTINEL:
                break
            if item is ABORTED_SENTINEL:
                # Abbruch: Gate war zu -> es wurden keine Tokens gesendet.
                # Ergebnis verwerfen, Request erneut halten (9.3 Idempotenz).
                req.requeued.clear()
                gate_open = False
                hold_start = time.monotonic()
                continue
            if item is ERROR_SENTINEL:
                err = req.error
                payload = {"error": {"message": str(err),
                                     "type": "upstream_error"}}
                await resp.write(b"data: " + json.dumps(payload).encode()
                                 + b"\n\ndata: [DONE]\n\n")
                return resp
            await resp.write(item)
        return resp
    except (ConnectionResetError, asyncio.CancelledError):
        log.info("client disconnected seq=%s", req.seq)
        sched.client_gone(req)
        raise
    finally:
        if req.state != "DONE":
            pass  # Scheduler behandelt Rest


async def _json_response(request: web.Request,
                         req: QueuedRequest) -> web.Response:
    assert req.completed is not None
    loop = asyncio.get_running_loop()
    deadline = loop.time() + config.MAX_CLIENT_HOLD_S + 4 * 3600
    status = None
    data = None
    while True:
        remaining = deadline - loop.time()
        if remaining <= 0:
            sched.client_gone(req)
            return web.json_response(
                {"error": {"message": "proxy wait limit reached",
                           "type": "proxy_wait_timeout"}}, status=504)
        try:
            status, data = await asyncio.wait_for(
                asyncio.shield(req.completed),
                timeout=min(remaining, 1.0))
            break
        except asyncio.TimeoutError:
            # aiohttp bricht Nicht-Streaming-Handler NICHT bei Client-
            # Disconnect ab (kein Write) -> Transport aktiv prüfen, sonst
            # bleibt der Request in der Queue und wird unnötig gesendet
            tr = request.transport
            if tr is None or tr.is_closing():
                log.info("client gone (poll) seq=%s -> aus Queue/Running",
                         req.seq)
                sched.client_gone(req)
                return web.json_response(
                    {"error": {"message": "client disconnected"}},
                    status=499)
        except asyncio.CancelledError:
            sched.client_gone(req)
            raise
        except UpstreamError as exc:
            return web.Response(status=exc.status, body=exc.body,
                                content_type="application/json")
        except Exception as exc:
            return web.json_response(
                {"error": {"message": f"upstream unreachable: {exc}",
                           "type": "upstream_unavailable"}}, status=503)
    if req.dropped:
        return web.json_response(
            {"error": {"message": "client gone"}}, status=499)
    return web.Response(status=status, body=data,
                        content_type="application/json")


# ---- /v1/models ----------------------------------------------------------
def _upstream_models() -> list:
    """Echte Modell-IDs aller AKTIVEN konfigurierten Upstreams (leer =
    REAL_MODEL), in Reihenfolge, dedupliziert."""
    ids = []
    for u in config.UPSTREAMS:
        if not u.active:
            continue
        m = u.model or config.REAL_MODEL
        if m and m not in ids:
            ids.append(m)
    return ids


async def models(_request: web.Request) -> web.Response:
    log.info("MODELS-ABFRAGE von %s", _request.remote)
    alias_ids = []
    for m in _upstream_models():
        alias_ids += [m,
                      m + config.CHAT_SUFFIX,
                      m + config.RESEARCH_SUFFIX,
                      m + config.CODING_SUFFIX]
    data = [{"id": i, "object": "model", "owned_by": "strata"}
            for i in alias_ids]
    return web.json_response({"object": "list", "data": data})


# ---- /health, /metrics ---------------------------------------------------
async def health(_request: web.Request) -> web.Response:
    return web.json_response({"status": "ok", "running":
                              len(sched.active) > 0,
                              "queued": len(sched.q)})


async def proxy_metrics(_request: web.Request) -> web.Response:
    return web.json_response(sched.snapshot())


async def _startup(_app: web.Application) -> None:
    sched.start()


async def _cleanup(_app: web.Application) -> None:
    await sched.stop()
    await strata.close()


def main() -> None:
    app = web.Application(client_max_size=64 * 1024 * 1024,
                          middlewares=[auth_middleware])
    # aiohttp>=3.10: Handler-Cancellation ist Standard
    app.router.add_post("/v1/chat/completions", chat_completions)
    app.router.add_get("/v1/models", models)
    app.router.add_get("/health", health)
    app.router.add_get("/metrics", proxy_metrics)
    app.on_startup.append(_startup)
    app.on_cleanup.append(_cleanup)
    if config.CFG_ERROR:
        log.error("%s — Config ignoriert, Env-Modus aktiv", config.CFG_ERROR)
    log.info("Model-Proxy startet auf :%s -> %s (idle_hold=%ss, "
             "abort<%.2f, max_hold=%ss, "
             "config=%s, downstream_tokens=[%s])",
             config.LISTEN_PORT,
             ", ".join(f"{u.url}"
                       + (" (token)" if u.token else "")
                       + (f" model={u.model}" if u.model else "")
                       + (f" slots={u.slots}" if u.slots != 1 else "")
                       + (" INAKTIV" if not u.active else "")
                       for u in config.UPSTREAMS),
             config.IDLE_HOLD_S,
             config.PREFILL_ABORT_THRESHOLD,
             config.MAX_CLIENT_HOLD_S,
             config.CONFIG_PATH if config.CFG else "env",
             ", ".join(sorted(set(config.DOWNSTREAM_TOKENS.values()))) or "aus")
    web.run_app(app, host="0.0.0.0", port=config.LISTEN_PORT,
                access_log=log, print=None,
                access_log_format='%r %s %b "%{User-Agent}i" from %a')


if __name__ == "__main__":
    main()
