"""Mock-Strata für Tests: simuliert Prefill-Fortschritt, Streaming, Cancel bei Disconnect."""
import asyncio
import json
import os
import time

from aiohttp import web

MODEL = os.getenv("MOCK_MODEL", "test-model")
PORT = int(os.getenv("MOCK_PORT", "19999"))
STALL_ALWAYS = os.getenv("MOCK_STALL_ALWAYS", "") == "1"  # immer keinen Byte liefern
SLOTS = int(os.getenv("MOCK_SLOTS", "1"))   # parallele Request-Slots (Test von MAX_UPSTREAM_SLOTS)
REQUIRE_TOKEN = os.getenv("MOCK_REQUIRE_TOKEN", "")  # >leer: 401 ohne passendes Bearer-Token
REJECT = os.getenv("MOCK_REJECT", "")  # z.B. "400": jeden Request mit diesem Status ablehnen
# Provider-Fehler bei HTTP 200 (NInfer-Worker-Crash-Simulation):
# MOCK_ERR_BODY=1    -> non-stream: 200 + {"error":{...}}-JSON
# MOCK_ERR_STREAM=1  -> stream: leerer role-Marker, dann data:{"error":...}, Stream-Ende
# MOCK_ERR_STREAM=2  -> stream: erst echte Tokens (w1,w2), dann Fehler (Gate-offen-Fall)
MOCK_ERR_BODY = os.getenv("MOCK_ERR_BODY", "") == "1"
MOCK_ERR_STREAM = os.getenv("MOCK_ERR_STREAM", "")
# Down-Detection-Test: nach MOCK_DOWN_AFTER_S Sekunden reagiert /health nicht
# mehr (503), simulierte unerwartete Down des Upstreams.
MOCK_DOWN_AFTER_S = float(os.getenv("MOCK_DOWN_AFTER_S", "0"))
_MOCK_T0 = time.monotonic()


def is_down() -> bool:
    """Down-Detection-Test: nach MOCK_DOWN_AFTER_S s ist der Upstream down
    (/health 503) und liefert keine Bytes mehr an in-flight Requests."""
    return MOCK_DOWN_AFTER_S > 0 and (time.monotonic() - _MOCK_T0) >= MOCK_DOWN_AFTER_S


def _check_auth(request: web.Request):
    """Simuliert ein Upstream mit API-Token-Pflicht (Test des Upstream-Weitergabe)."""
    if not REQUIRE_TOKEN:
        return None
    auth = request.headers.get("Authorization", "")
    tok = auth[7:].strip() if auth.lower().startswith("bearer ") else ""
    if tok != REQUIRE_TOKEN:
        return web.json_response({"error": "unauthorized"}, status=401)
    return None

STATE = {"phase": None, "prompt_read": None, "prompt_total": None,
         "state": "idle", "queued": 0, "generated": 0,
         "prefill_tok_s_mean": 530.0, "elapsed_s": None}
CURRENT = asyncio.Semaphore(SLOTS)  # N parallele Slots; jeder Request nimmt ein Permit
CANCEL_LOG = []
ACTIVE = 0   # aktuell laufende Requests (nach Semaphore)
PEAK = 0     # max. gleichzeitige Requests (Load-Balancing-Nachweis)


async def concurrency(_r):
    return web.json_response({"active": ACTIVE, "peak": PEAK, "slots": SLOTS})


async def metrics(_r):
    return web.json_response({"engine": {"model": MODEL},
                              "live": dict(STATE)})


async def health(_r):
    if MOCK_DOWN_AFTER_S > 0 and (time.monotonic() - _MOCK_T0) >= MOCK_DOWN_AFTER_S:
        return web.json_response({"status": "down"}, status=503)
    return web.json_response({"status": "ok", "max_context": 524288,
                              "model": MODEL,
                              "loaded": True})


async def models(_r):
    denied = _check_auth(_r)
    if denied:
        return denied
    return web.json_response({"object": "list", "data": [
        {"id": MODEL, "object": "model"}]})


async def completions(request: web.Request):
    denied = _check_auth(request)
    if denied:
        return denied
    if REJECT:
        return web.json_response({"error": "rejected by mock"},
                                 status=int(REJECT))
    body = await request.json()
    model = body.get("model")
    if model != MODEL:
        return web.json_response({"error": "unknown model " + str(model)},
                                 status=404)
    # Promptgröße aus messages ableiten (Test-Konvention)
    msgs = json.dumps(body.get("messages", []))
    n_prompt = int(len(msgs))  # 1 Zeichen = 1 "Token" für Tests
    stream = body.get("stream", False)
    prefill_s = float(body.get("mock_prefill_s", 0))
    gen_s = float(body.get("mock_gen_s", 0.5))
    stall_s = float(body.get("mock_stall_s", 0))  # >0: KEINE Bytes, laeuft als "Prefill" ewig

    await CURRENT.acquire()
    global ACTIVE, PEAK
    ACTIVE += 1
    PEAK = max(PEAK, ACTIVE)
    # Abort-Logik nutzt Dauer-Schwelle: expected = prompt_total/prefill_tok_s_mean.
    # Damit die simulierte Prefill-Dauer (=prefill_s) korrekt erwartet wird,
    # muss die Rate künstlich zu total/prefill_s gesetzt sein.
    STATE.update(state="processing", phase="reading the prompt",
                 prompt_total=n_prompt, prompt_read=0, generated=0,
                 prefill_tok_s_mean=(n_prompt / prefill_s if prefill_s > 0
                                     else 530.0),
                 elapsed_s=0)
    t0 = time.monotonic()

    def gone():
        tr = request.transport
        return tr is None or tr.is_closing()

    cancelled = False
    try:
        resp = web.StreamResponse() if stream else None
        if stream:
            await resp.prepare(request)
        if MOCK_ERR_BODY and not stream:
            return web.json_response({"error": {"code": None,
                                                "message": "mock provider failure",
                                                "type": "internal_error"}})
        # Stall-Simulation: echte Prefill-Hang — NICHTS schreiben, ewig "reading"
        actual_stall = stall_s > 0 or STALL_ALWAYS
        if actual_stall:
            STATE.update(phase="reading the prompt", prompt_read=0,
                         prompt_total=n_prompt)
            try:
                await asyncio.sleep(3600)   # hängt bis Proxy disconnect
            except asyncio.CancelledError:
                CANCEL_LOG.append({"model": model, "prompt_total": n_prompt,
                                   "prompt_read": STATE["prompt_read"],
                                   "phase": STATE["phase"], "stall": True})
                raise
        # Prefill-Simulation
        steps = 20
        for i in range(1, steps + 1):
            await asyncio.sleep(prefill_s / steps)
            if is_down():  # Upstream down: keine Bytes mehr (simuliertes Down)
                try:
                    await asyncio.sleep(3600)
                except asyncio.CancelledError:
                    raise
                return web.Response(status=499)
            if gone():  # Client-Disconnect -> Arbeit stoppen (wie Strata)
                CANCEL_LOG.append({"model": model, "prompt_total": n_prompt,
                                   "prompt_read": STATE["prompt_read"],
                                   "phase": STATE["phase"]})
                return web.Response(status=499)
            STATE["prompt_read"] = int(n_prompt * i / steps)
            STATE["elapsed_s"] = round(time.monotonic() - t0, 1)
            if stream:
                await resp.write(b": pp keepalive\n\n")
        STATE.update(phase="answering", prompt_read=n_prompt)
        if stream and MOCK_ERR_STREAM:
            # Worker-Crash nach Prefill: leerer Marker, (ab Modus 2: echte
            # Tokens), dann Fehler-Payload, danach Stream-Ende ohne [DONE].
            await resp.write(b'data: {"id":"mock","object":"chat.completion.'
                             b'chunk","choices":[{"index":0,"delta":{"role":'
                             b'"assistant","content":""}}]}\n\n')
            if MOCK_ERR_STREAM == "2":
                for i in (1, 2):
                    await asyncio.sleep(gen_s / 5)
                    c = {"id": "mock", "object": "chat.completion.chunk",
                         "choices": [{"index": 0,
                                      "delta": {"content": f"w{i}"}}]}
                    await resp.write(b"data: " + json.dumps(
                        c, separators=(",", ":")).encode() + b"\n\n")
            await asyncio.sleep(0.5)
            await resp.write(b'data: {"error":{"code":null,"message":'
                             b'"mock provider failure","type":'
                             b'"internal_error"}}\n\n')
            return resp
        # Generierung
        n_chunks = 5
        for i in range(1, n_chunks + 1):
            await asyncio.sleep(gen_s / n_chunks)
            if is_down():  # Upstream down: keine Bytes mehr
                try:
                    await asyncio.sleep(3600)
                except asyncio.CancelledError:
                    raise
                return web.Response(status=499)
            if gone():
                CANCEL_LOG.append({"model": model, "prompt_total": n_prompt,
                                   "prompt_read": STATE["prompt_read"],
                                   "phase": STATE["phase"]})
                return web.Response(status=499)
            STATE["generated"] = i
            chunk = {"id": "mock", "object": "chat.completion.chunk",
                     "choices": [{"index": 0,
                                  "delta": {"content": f"w{i}"}}]}
            if stream:
                # kompakt wie echte Engines (NInfer/Strata/llama.cpp senden
                # ohne Leerstellen -> Muster-Erkennung im Proxy realitaetsnah)
                await resp.write(b"data: " + json.dumps(
                    chunk, separators=(",", ":")).encode() + b"\n\n")
        if stream:
            await resp.write(b"data: [DONE]\n\n")
            return resp
        return web.json_response({
            "id": "mock", "object": "chat.completion", "model": model,
            "choices": [{"index": 0, "finish_reason": "stop",
                         "message": {"role": "assistant",
                                     "content": "mock-answer"}}],
            "usage": {"prompt_tokens": n_prompt,
                      "completion_tokens": n_chunks}})
    except (ConnectionResetError, asyncio.CancelledError):
        cancelled = True
        CANCEL_LOG.append({"model": model, "prompt_total": n_prompt,
                           "prompt_read": STATE["prompt_read"],
                           "phase": STATE["phase"]})
        raise
    finally:
        STATE.update(state="idle", phase=None, prompt_read=None,
                     prompt_total=None, generated=None, elapsed_s=None)
        ACTIVE -= 1
        CURRENT.release()


def cancel_log(_r):
    return web.json_response(CANCEL_LOG)


app = web.Application()
app.router.add_get("/metrics", metrics)
app.router.add_get("/health", health)
app.router.add_get("/v1/models", models)
app.router.add_post("/v1/chat/completions", completions)
app.router.add_get("/cancel_log", cancel_log)
app.router.add_get("/concurrency", concurrency)

if __name__ == "__main__":
    print(f"MOCK-START {MODEL} port={PORT} down_after={MOCK_DOWN_AFTER_S}", flush=True)
    web.run_app(app, host="127.0.0.1", port=PORT, print=None,
                access_log=None)
