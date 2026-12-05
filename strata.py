"""Upstream-Client: streamende Weiterleitung, SSE-Parsing, Heartbeat-Erzeugung."""
from __future__ import annotations

import asyncio
import json
import logging
import time

import aiohttp

import config
from queue_ import ERROR_SENTINEL, SENTINEL, QueuedRequest

log = logging.getLogger("proxy.strata")


class UpstreamError(Exception):
    def __init__(self, status: int, body: bytes, detail: str | None = None) -> None:
        super().__init__(detail or f"upstream {status}")
        self.status = status
        self.body = body


class StallError(Exception):
    """Upstream-Prefill-Hang: kein Byte fuer STALL_S am Strom geliefert."""


def _provider_error_payload(payload: bytes) -> bool:
    """Erkennt Provider-Fehler in einem HTTP-200-Payload (Fix Nov 2026).

    NInfer leitet bei Worker-Crash die interne Fehlermeldung als SSE-/JSON-
    Payload in den Stream, Status bleibt 200 -> proxy reichte bisher das
    Error-JSON ungefiltert an Open WebUI weiter. Klassifikation strukturell
    (kein Substring-Treffer auf Modell-Content): JSON-Payload mit Top-Level
    'error' (dict) ODER {'code','message','type'}-Form ohne 'choices'.
    """
    for line in payload.splitlines():
        line = line.strip()
        if line.startswith(b"data:"):
            line = line[5:].strip()
        if not line or line == b"[DONE]":
            continue
        try:
            obj = json.loads(line)
        except ValueError:
            continue
        if isinstance(obj, dict) and "choices" not in obj:
            if isinstance(obj.get("error"), dict):
                return True
            if "message" in obj and "type" in obj and "content" not in obj:
                return True
    return False


def _has_real_content(buf: bytes) -> bool:
    """True bei echtem content-/reasoning-Delta. Leere role-Marker und
    SSE-Keepalives (": ...") zaehlen nicht — Signal fuer Gate oeffnen und
    fuer die Requeue-Idempotenzgrenze (Fix Nov 2026)."""
    return ((b'"content":"' in buf and b'"content":""' not in buf)
            or (b'"reasoning_content":"' in buf
                and b'"reasoning_content":""' not in buf))

# read_timeout=None: Strata-Prefills dauern 7-12 min ohne Bytes (3.4)
_TIMEOUT = aiohttp.ClientTimeout(total=None, connect=10, sock_read=None)


class StrataClient:
    def __init__(self) -> None:
        self._session: aiohttp.ClientSession | None = None
        self._upstream_index = 0      # aktuell aktiver Upstream (nur get_json/Proben)
        # Straf-Logik (Load-Balancing): idx -> monotonic-Deadline. Ein Upstream,
        # der verbunden/verbindungsfehlerhaft oder stallte, wird für diese Zeit
        # bei der Zuteilung uebersprungen (sonst Stall-/Failover-Schleifen).
        self._penalized: dict[int, float] = {}

    def penalize(self, idx: int, secs: float) -> None:
        until = time.monotonic() + secs
        if until > self._penalized.get(idx, 0):
            self._penalized[idx] = until
            log.warning("penalty: upstream[%d] %s fuer %.0fs blockiert",
                        idx, config.UPSTREAMS[idx].url, secs)

    def is_penalized(self, idx: int) -> bool:
        until = self._penalized.get(idx, 0)
        if until and until <= time.monotonic():
            del self._penalized[idx]
            return False
        return bool(until)

    @property
    def active_upstream(self) -> str:
        return config.UPSTREAMS[self._upstream_index].url

    def _up(self) -> config.Upstream:
        return config.UPSTREAMS[self._upstream_index]

    def _fallback(self) -> None:
        """Auf den nächsten Upstream in der Liste wechseln (Ring)."""
        self._upstream_index = (self._upstream_index + 1) % len(config.UPSTREAMS)
        log.warning("failover: upstream gewechselt zu %s (index %d/%d)",
                    self.active_upstream, self._upstream_index,
                    len(config.UPSTREAMS))

    async def session(self) -> aiohttp.ClientSession:
        if self._session is None or self._session.closed:
            self._session = aiohttp.ClientSession(timeout=_TIMEOUT)
        return self._session

    @staticmethod
    def _headers(up: config.Upstream) -> dict:
        """Authorization-Header fuer ein Upstream. Leerer Token -> kein Header."""
        return {"Authorization": f"Bearer {up.token}"} if up.token else {}

    async def close(self) -> None:
        if self._session and not self._session.closed:
            await self._session.close()

    async def get_json(self, path: str, _round: int = 0):
        """GET auf einen lebenden Upstream; bei Verbindungsfehler Failover (einmal)."""
        if _round >= len(config.UPSTREAMS):
            return None
        if not self._up().active:
            # deaktiviert: weiterrotieren, nicht proben
            self._fallback()
            return await self.get_json(path, _round + 1)
        url = self.active_upstream.rstrip("/") + path
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                async with s.get(url, headers=self._headers(self._up())) as r:
                    if r.status != 200:
                        return None
                    return await r.json(content_type=None)
        except OSError:
            # Verbindungsfehler (Upstream weg): weiterrotieren
            self._fallback()
            return await self.get_json(path, _round + 1)
        except asyncio.TimeoutError:
            self._fallback()
            return await self.get_json(path, _round + 1)

    async def get_json_at(self, idx: int, path: str):
        """GET auf ein BESTIMMTES Upstream (ohne Failover) — fuer /metrics pro
        Upstream im Load-Balancing-Betrieb.

        Strata liefert JSON (live-Block); NInfer liefert auf /metrics
        Prometheus-Text. Beides wird verstanden: JSON -> unveraendert,
        Prometheus-Text -> Dict {counter_name: float} (nur skalarwertige
        Zeilen ohne Labels), leer/Nicht-JSON/Nicht-Prometheus -> None."""
        up = config.UPSTREAMS[idx]
        try:
            async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=5)) as s:
                async with s.get(up.url.rstrip("/") + path,
                                 headers=self._headers(up)) as r:
                    if r.status != 200:
                        return None
                    text = await r.text()
                    if not text.strip():
                        return None
                    if text.lstrip().startswith(("{", "[")):
                        return json.loads(text)
                    # Prometheus-Text: skalarwertige Counter ohne Labels parsen
                    prom = {}
                    for line in text.splitlines():
                        line = line.strip()
                        if not line or line.startswith("#") or "{" in line:
                            continue
                        try:
                            name, _, val = line.partition(" ")
                            prom[name] = float(val)
                        except ValueError:
                            continue
                    return prom or None
        except (OSError, asyncio.TimeoutError, ValueError):
            return None

    async def check_health(self, idx: int) -> bool:
        """GET /health auf ein BESTIMMUTES Upstream (ohne Failover) mit kurzem
        Timeout. True = Upstream gesund und ready (HTTP 200). False = down,
        Timeout, Verbindungsfehler oder Nicht-200. Wird vor jeder
        Request-Zuweisung genutzt: ein downer Upstream wird uebersprungen,
        Requests laufen auf den gesunden Upstreams."""
        up = config.UPSTREAMS[idx]
        if not up.active:
            return False
        url = up.url.rstrip("/") + getattr(up, "health_path", "/health")
        try:
            async with aiohttp.ClientSession(
                    timeout=aiohttp.ClientTimeout(total=2)) as s:
                async with s.get(url, headers=self._headers(up)) as r:
                    log.debug("check_health[%d] %s -> %d", idx, url, r.status)
                    return r.status == 200
        except (OSError, asyncio.TimeoutError, aiohttp.ClientError, ValueError) as e:
            log.debug("check_health[%d] %s -> ERROR %s (%r)", idx, url,
                      type(e).__name__, getattr(e, "errno", e))
            return False

    async def run(self, req: QueuedRequest) -> str:
        """Request an das zugewiesene Upstream senden und Ergebnis liefern.

        Upstream-Wahl: der Scheduler weist req.upstream_idx zu (Load-Balancing).
        Bei Verbindungsfehlern rotiert DIESER Request pro Versuch durch den
        Ring (Failover); der fehlerhafte Upstream bekommt eine kurze Penalty
        und wird bei der naechsten Zuteilung uebersprungen.

        Returns: 'done' | 'aborted' | 'requeue' | 'error'
        ('aborted' = Task wurde per cancel() beendet -> Upstream-Disconnect;
         'requeue' = Upstream hat den Request per HTTP>=400 abgelehnt ->
         zurueck in die Queue, anderes Upstream/slot versucht es)
        """
        body = dict(req.body)
        body["stream"] = req.stream
        # default_max_tokens-Injektion pro Upstream: nur wenn der CLIENT
        # keines der beiden Limit-Felder setzt. client_mt wird VOR der
        # Injektion ermittelt, damit ein Wert vom Failover-Versuch eines
        # anderen Upstreams nicht haengen bleibt.
        client_mt = ("max_tokens" in body) or ("max_completion_tokens" in body)
        # reasoning_effort-Injektion pro Upstream (Dez 2026), gleiche Semantik
        # wie default_max_tokens: nur wenn der CLIENT gar keinen Denk-Modus
        # vorgibt. Als Client-Vorgabe zaehlen reasoning_effort, reasoning
        # (Responses-Stil) und chat_template_kwargs mit enable_thinking oder
        # reasoning_effort — die duerfen NICHT ueberschrieben werden.
        _ctk = body.get("chat_template_kwargs")
        client_re = ("reasoning_effort" in body or "reasoning" in body
                     or (isinstance(_ctk, dict)
                         and ("enable_thinking" in _ctk
                              or "reasoning_effort" in _ctk)))
        n = len(config.UPSTREAMS)
        start_idx = (req.upstream_idx if req.upstream_idx is not None
                     else self._upstream_index)
        for attempt in range(n):
            idx = (start_idx + attempt) % n
            up = config.UPSTREAMS[idx]
            if not up.active or idx in req.tried_upstreams:
                # hart deaktiviert ODER dieses Upstream hat den Request schon
                # abgelehnt -> nicht erneut versuchen
                continue
            req.provider_error = None
            # Remapping (Abschnitt 4): pro Upstream konfigurierbares Modell-ID,
            # leer = globales REAL_MODEL.
            body["model"] = up.model or config.REAL_MODEL
            if not client_mt:
                # Injektion NUR wenn der Client kein Limit gesetzt hat;
                # vorher alten injizierten Wert des Failover-Vorgaengers
                # entfernen, damit Upstream-Defaults sich nicht vermischen.
                body.pop("max_tokens", None)
                if up.default_max_tokens:
                    body["max_tokens"] = up.default_max_tokens
            if not client_re:
                # Wie oben: Failover-Reste des Vorgaenger-Upstreams entfernen,
                # dann den Default DIESES Upstreams setzen ("" = nichts).
                body.pop("reasoning_effort", None)
                if up.reasoning_effort:
                    body["reasoning_effort"] = up.reasoning_effort
            url = up.url.rstrip("/") + "/v1/chat/completions"
            try:
                async with (await self.session()).post(
                        url, json=body, headers=self._headers(up)) as resp:
                    if resp.status >= 400:
                        data = await resp.read()
                        log.warning("upstream status %s (seq=%s, %s): %s -> "
                                    "Requeue, anderes Upstream versucht",
                                    resp.status, req.seq, up.url, data[:300])
                        req.tried_upstreams.add(idx)
                        req.error = UpstreamError(resp.status, data)
                        req.result = (resp.status, data)
                        # KEIN ERROR_SENTINEL: zurueck in die Queue, ein anderes
                        # Upstream/slot versucht es (Idempotenz: es wurden noch
                        # keine Tokens an den Client gesendet).
                        return "requeue"
                    if req.stream:
                        await self._stream_with_stall_guard(req, resp)
                        if getattr(req, "stalled", False):
                            # Prefill-Hang: requeue. Der Scheduler weist beim
                            # naechsten Start neu zu — die Penalty laesst den
                            # stallenden Upstream in der Zwischenzeit links liegen.
                            self.penalize(idx, max(60.0, config.STALL_S))
                            req.error = StallError(
                                f"kein Byte fuer {config.STALL_S}s")
                            log.warning("STALL->abort seq=%s "
                                        "(requeue, upstream[%d] Penalty)",
                                        req.seq, idx)
                            return "aborted"
                        pe = req.provider_error
                        if pe is not None:
                            # Fix Nov 2026: Upstream meldet Worker-Crash als
                            # Fehler-Payload in einem HTTP-200-Stream (NInfer
                            # 'resource subtraction underflow ...'). Wie
                            # HTTP>=400 behandeln: Rejection-Requeue, solange
                            # noch KEIN echtes Content-/Reasoning-Token an den
                            # Client ging (SSE-Kommentare/leere Marker sind
                            # ungefaehrlich duplizierbar -> Idempotenz given).
                            # Nach echten Tokens ist Requeue nicht mehr
                            # moeglich (Duplikate) -> sauberer Abbruch statt
                            # Error-JSON-Muell.
                            self.penalize(idx, 30.0)
                            req.tried_upstreams.add(idx)
                            req.error = UpstreamError(
                                200, pe,
                                detail="engine reported provider error "
                                       "mid-stream (worker crash)")
                            if not req.content_sent:
                                log.warning("PROVIDER-ERR seq=%s (%s) -> "
                                            "Requeue, anderes Upstream versucht "
                                            "(upstream[%d] 30s Penalty)",
                                            req.seq, up.url, idx)
                                return "requeue"
                            log.warning("PROVIDER-ERR seq=%s (echte Token "
                                        "gesendet) -> Fehler an Client",
                                        req.seq)
                            req.chunks.put_nowait(ERROR_SENTINEL)
                            return "error"
                        if req.error is not None:
                            # Stream-Error (ConnectionDrop mid-Stream, Fix
                            # Okt 2025): Client bekommt ERROR_SENTINEL statt
                            # truncated Stream -> sauberes 502 statt "upstream 500".
                            req.chunks.put_nowait(ERROR_SENTINEL)
                            return "error"
                        req.chunks.put_nowait(SENTINEL)
                    else:
                        data = await resp.read()
                        if _provider_error_payload(data):
                            # Fix Nov 2026: non-streamender 200-Response mit
                            # Fehler-JSON (NInfer-Crash) = Abwiegs wie
                            # HTTP>=400: Rejection-Requeue auf anderes Upstream.
                            self.penalize(idx, 30.0)
                            req.tried_upstreams.add(idx)
                            req.error = UpstreamError(resp.status, data)
                            req.result = (resp.status, data)
                            log.warning("PROVIDER-ERR seq=%s (200 + Fehler-JSON "
                                        "von %s) -> Requeue, anderes Upstream "
                                        "versucht (upstream[%d] 30s Penalty)",
                                        req.seq, up.url, idx)
                            return "requeue"
                        req.result = (resp.status, data)
                    return "done"
            except (OSError, asyncio.TimeoutError, aiohttp.ClientError):
                # Verbindungsfehler (Upstream weg): diesem Request naechstes
                # Upstream im Ring geben, defekten kurz bestrafen.
                self.penalize(idx, 15.0)
                if attempt < n - 1:
                    log.warning("failover retry seq=%s -> %s", req.seq,
                                config.UPSTREAMS[(start_idx + attempt + 1) % n].url)
                    continue
                log.error("upstream unerreichbar seq=%s (%d versuche)",
                          req.seq, n)
                req.error = exc = Exception(
                    "upstream unreachable nach %d versuchen" % n)
                if req.stream:
                    req.chunks.put_nowait(SENTINEL)
                return "error"
            except asyncio.CancelledError:
                # Upstream-Verbindung geschlossen = Strata bricht ab (3.3).
                # Prioritäts-Abort (Client noch da): KEIN SENTINEL legen, sonst
                # bricht proxy._stream_response sofort ab (Z.99), bevor das
                # ABORTED_SENTINEL aus scheduler._run (requeue) gelesen wird ->
                # Requeue-Stream would stay dead (T4c/T11b). scheduler._run legt
                # das ABORTED_SENTINEL. Nur bei echtem Client-Disconnect (dropped)
                # Stream beenden.
                if req.stream and req.dropped:
                    req.chunks.put_nowait(SENTINEL)
                log.info("ABORTED seq=%s nach %.1fs (Prefill-Arbeit verfällt)",
                         req.seq, req.waited())
                return "aborted"
            except Exception as exc:
                log.error("upstream error seq=%s: %s", req.seq, exc)
                req.error = exc
                if req.stream:
                    req.chunks.put_nowait(SENTINEL)
                return "error"
        if req.tried_upstreams and isinstance(req.error, UpstreamError):
            # Alle konfigurierten Upstreams haben diesen Request abgelehnt:
            # die letzte Ablehnung geht an den Client (kein Endlos-Requeue).
            log.warning("alle %d Upstream(s) haben seq=%s abgelehnt -> "
                        "letzte Ablehnung an Client", n, req.seq)
            if req.stream:
                req.chunks.put_nowait(ERROR_SENTINEL)
            return "error"
        # Kein einziges Upstream aktiv/versuchbar.
        log.error("kein aktives Upstream konfiguriert seq=%s", req.seq)
        req.error = Exception("kein aktives Upstream konfiguriert")
        if req.stream:
            req.chunks.put_nowait(ERROR_SENTINEL)
        return "error"

    async def _stream_with_stall_guard(self,
                                       req: QueuedRequest,
                                       resp: aiohttp.ClientResponse) -> None:
        """Liefert Stream-Chunks weiter; stoppt, wenn STALL_S kein neues Byte kam.

        Der Upstream-Read laeuft im Reader-Task; ein Watchdog misst die Zeit seit
        dem letzten Byte. Bei Stillstand (Prefill-Hang am einzigen Slot) wird der
        Reader gekillt und req.stalled gesetzt -> run() requeued + failovert.
        STALL_S==0 deaktiviert den Guard (Reader laeuft unbegrenzt wie zuvor).
        """
        stall = config.STALL_S
        last_byte = [time.monotonic()]  # mutable, vom Reader geschrieben
        done = asyncio.Event()

        async def reader() -> None:
            # Fix Nov 2026: Chunks werden gepuffert, solange das Gate zu ist,
            # und als Einheit klassifiziert (ein Fehler-Payload kann ueber
            # TCP-Chunk-Grenzen gesplittet sein). Erst mit echten Tokens
            # wird geflusht und das Gate geoeffnet.
            pending: list = []
            try:
                async for chunk in resp.content.iter_any():
                    last_byte[0] = time.monotonic()
                    if req.gate.is_set():
                        # Nach offenem Gate: Fehler nur noch erkennen (kein
                        # Requeue mehr moeglich, es wurden schon Tokens
                        # gesendet) und NICHT als Daten-Muell weiterleiten.
                        if b'"error"' in chunk and _provider_error_payload(chunk):
                            req.provider_error = chunk
                            return
                        if _has_real_content(chunk):
                            req.content_sent = True
                        req.chunks.put_nowait(chunk)
                        continue
                    pending.append(chunk)
                    buf = b"".join(pending)
                    if b'"error"' in buf and _provider_error_payload(buf):
                        # Error-Payload geht NICHT an den Client; der Request
                        # wird idempotent requeued (es ging noch kein Token
                        # raus, Gate war zu).
                        req.provider_error = buf
                        pending.clear()
                        return
                    # Gate beim ersten echten Daten-Token oeffnen: ein Request,
                    # der echte Tokens liefert, ist sicher im Decode (nicht
                    # mehr im Prefill) — unabhängig davon, ob die globalen
                    # Prometheus-Gauges parallelen Prefill anderer Slots melden.
                    # Nur data:-Chunks mit TATSÄCHLICHEM Inhalt zaehlen.
                    # Messung Okt 2026 (NInfer/Swift preserve-thinking):
                    #   2.0 s  -> leerer role-Marker  {"content":"","role":"assistant"}
                    #   Prefill-Ende (~226 s bei 60k) -> erste echte Token als
                    #                    "reasoning_content":"..." , spaeter content
                    # Leere Marker und SSE-Keepalives (": ") duerfen das Gate
                    # NICHT oeffnen, sonst ist der Prefiller sofort
                    # nicht-abortbar (altes CHAT-Haenger-Problem).
                    has_real = _has_real_content(buf)
                    if has_real:
                        req.gate.set()
                        log.info("GATE-OPEN (tokens) seq=%s", req.seq)
                        req.content_sent = True
                    for p in pending:
                        req.chunks.put_nowait(p)
                    pending.clear()
            finally:
                if pending:
                    # Stream-Ende beim Puffern: Rest ungefaehrlich ausliefern
                    for p in pending:
                        req.chunks.put_nowait(p)
                done.set()

        async def watchdog() -> None:
            if stall <= 0 and config.DOWN_DETECT_S <= 0:
                # beide Guards deaktiviert -> Reader laeuft unbegrenzt
                await done.wait()
                return
            while not done.is_set():
                idle = time.monotonic() - last_byte[0]
                # 1) Klassischer Stall (STALL_S, default 900s): Prefill-Hang,
                #    sofort requeue (kein /health-Check nötig).
                if stall > 0 and idle >= stall:
                    req.stalled = True
                    return  # Reader wird unten gecancelt
                # 2) Down-Detection (2026-10-23): DOWN_DETECT_S (30s) ohne Byte
                #    UND /health reagiert nicht -> der Upstream ist down. Genau
                #    DIESER Request wird requeued + auf einen anderen Upstream
                #    geroutet (run() setzt req.stalled -> Requeue). Ein gesunder
                #    Upstream, der nur lange prefillt, reagiert auf /health und
                #    wird NICHT touchiert.
                if (config.DOWN_DETECT_S > 0 and idle >= config.DOWN_DETECT_S
                        and req.upstream_idx is not None):
                    if not await self.check_health(req.upstream_idx):
                        req.stalled = True
                        log.warning("DOWN-DETECT seq=%s: Upstream[%d] %s reagiert "
                                    "nicht auf /health nach %.0fs -> Requeue auf "
                                    "anderen Upstream",
                                    req.seq, req.upstream_idx,
                                    config.UPSTREAMS[req.upstream_idx].url, idle)
                        return
                await asyncio.sleep(5)

        reader_task = asyncio.create_task(reader())
        wdt = asyncio.create_task(watchdog())
        done_, _ = await asyncio.wait({reader_task, wdt},
                                      return_when=asyncio.FIRST_COMPLETED)
        wdt.cancel()
        if not reader_task.done():
            reader_task.cancel()
        # ConnectionError mid-Stream erkennen: reader_Task hat eine
        # aiohttp-Exception geworfen → Stream ist truncated. Flag setzen,
        # damit run() "error" statt "done" liefert (Fix Okt 2025:
        # Open WebUI "upstream 500" bei truncated SSE).
        reader_exc = None
        for t in done_ | {reader_task, wdt}:
            try:
                await t
            except asyncio.CancelledError:
                pass
            except Exception as exc:
                if t is reader_task and not req.stalled:
                    reader_exc = exc
        if reader_exc is not None:
            log.warning("STREAM-ERR seq=%s: %s (%s) -> error",
                        req.seq, type(reader_exc).__name__, reader_exc)
            req.error = reader_exc
