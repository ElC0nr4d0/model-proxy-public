"""Scheduler: entscheidet Starts/Abbrüche, pollt /metrics (2 s).

Unterstützt bis zu ``config.MAX_UPSTREAM_SLOTS`` gleichzeitig aktive
Upstream-Requests (Default 1 = bisheriges serialisiertes Verhalten). Mit 2
nutzt er die Strata-2-Slot-Parallelität: zwei Konversationen dekodieren
gleichzeitig statt hintereinander.
"""
from __future__ import annotations

import asyncio
import hashlib
import logging
import time

import config
from queue_ import (ABORTED_SENTINEL, ERROR_SENTINEL, SENTINEL,
                    PriorityQueue, QueuedRequest)
from strata import StrataClient

log = logging.getLogger("proxy.scheduler")


class Scheduler:
    def __init__(self, strata: StrataClient) -> None:
        self.q = PriorityQueue()
        self.strata = strata
        self.active: list[QueuedRequest] = []   # bis zu MAX_UPSTREAM_SLOTS laufende
        self.run_tasks: dict[int, asyncio.Task] = {}  # seq -> task
        self.last_high: float = 0.0          # monotonic; 0 = nie -> LOW darf sofort
        self.stats = {"high": 0, "mid": 0, "low": 0, "done": 0, "aborted": 0,
                      "errors": 0, "dropped": 0, "started": 0,
                      "requeued": 0, "waits": []}
        self._loop: asyncio.Task | None = None
        # /health-State pro Upstream (vor jeder Zuweisung geprüft). True =
        # gesund/ready, False = down. Default (noch nie geprüft) = True, damit
        # ein Start ohne vorab-Check nicht blockiert wird.
        self._upstream_health: dict[int, bool] = {}
        self._health_checked_at: float = 0.0

    # ---- Eingang -------------------------------------------------------
    def submit(self, req: QueuedRequest) -> None:
        # last_high wird NICHT mehr beim Eingang gesetzt, sondern erst beim
        # CHAT-ABschluss in _run (outcome done/error): Die 120s-Ruhe
        # (IDLE_HOLD) soll ab CHAT-Ende zaehlen, nicht ab Enqueue — sonst
        # starten CODINGs waehrend ein laengerer CHAT noch laeuft.
        if req.priority == config.CHAT_PRIO:
            self.stats["high"] += 1
        elif req.priority == config.RESEARCH_PRIO:
            self.stats["mid"] += 1
        else:
            self.stats["low"] += 1
        self.q.push(req)
        log.info("ENQUEUE prio=%s seq=%s stream=%s queue=%d%s",
                 self._prio_name(req.priority),
                 req.seq, req.stream, len(self.q),
                 f" client={req.client}" if req.client else "")

    def _prio_name(self, prio: int) -> str:
        return {config.CHAT_PRIO: "CHAT", config.RESEARCH_PRIO: "RESEARCH",
                config.CODING_PRIO: "CODING"}.get(prio, f"P{prio}")

    # ---- Upstream-Zuteilung (Load-Balancing) ------------------------------
    def _preferred_upstream(self, client: str) -> int | None:
        """Client-Affinity: explizite Präferenz (Config) > stabiler Hash (md5).
        1. Wenn der Client in CLIENT_UPSTREAM_PREFERENCES steht -> erste passende
           aktive Upstream-URL aus der Liste (in Config-Reihenfolge).
        2. Sonst: stabiler Hash (md5) des Client-Namens -> preferred Upstream-Index
           (nur unter den aktiven Upstreams). Stabiler Hash = PYTHONHASHSEED-
           unabhängig und nach Proxy-Restart identisch, damit der Client am
           selben Upstream bleibt und dessen conversation-cache (Prefill)
           erhalten bleibt.
        Liefert None, wenn kein Client oder keine aktiven Upstreams."""
        if not client:
            return None
        active = [i for i, u in enumerate(config.UPSTREAMS) if u.active]
        if not active:
            return None
        # 1. Explizite Präferenz aus der Config
        pref_urls = config.CLIENT_UPSTREAM_PREFERENCES.get(client)
        if pref_urls:
            for url in pref_urls:
                for i in active:
                    if config.UPSTREAMS[i].url == url:
                        return i
        # 2. Hash-Fallback (bestehendes Verhalten)
        h = int.from_bytes(hashlib.md5(client.encode()).digest()[:4], "big")
        return active[h % len(active)]

    def _upstream_ok(self, i: int) -> bool:
        """Upstream ist aktiv (config) UND gesund (letzter /health-Check).
        Default bei noch nie geprüftem Upstream = True (kein Start-Blocker)."""
        if not (0 <= i < len(config.UPSTREAMS)):
            return False
        u = config.UPSTREAMS[i]
        if not u.active:
            return False
        return self._upstream_health.get(i, True)

    async def _refresh_health(self) -> None:
        """/health für alle aktiven Upstreams parallel prüfen (vor Zuweisung).
        Wird am Anfang jedes Ticks aufgerufen; das Ergebnis ist für alle
        Zuweisungen dieses Ticks gültig. Ein downer Upstream (Timeout,
        Verbindungsfehler, Nicht-200) wird False -> in _pick_upstream
        uebersprungen, Requests laufen auf den gesunden Upstreams. Der Check
        hat ein kurzes Timeout und laeuft parallel, damit er den Tick nicht
        veraengt."""
        now = time.monotonic()
        # frisch genug (innerhalb des Poll-Intervalls) -> nicht erneut prüfen
        if now - self._health_checked_at < config.METRICS_POLL_S:
            return
        idxs = [i for i, u in enumerate(config.UPSTREAMS) if u.active]
        if not idxs:
            return
        results = await asyncio.gather(
            *(self.strata.check_health(i) for i in idxs),
            return_exceptions=True)
        for i, r in zip(idxs, results):
            healthy = (r is True)
            prev = self._upstream_health.get(i, True)
            self._upstream_health[i] = healthy
            if healthy != prev:
                log.warning("HEALTH Upstream[%d] %s -> %s",
                            i, config.UPSTREAMS[i].url,
                            "gesund" if healthy else "DOWN (uebersprungen)")
        self._health_checked_at = now

    def _pick_upstream(self, req: QueuedRequest | None = None,
                       skip_chat_upstreams: bool = False) -> int | None:
        """Upstream-Prioritaet: fuellt erst ALLE Slots des ersten aktiven
        Upstreams (Config-Reihenfolge), dann die des naechsten usw. So wird der
        erste Upstream (i.d.R. der lokale Worker) zuerst satt ausgelastet,
        bevor der naechste (z.B. OpenRouter) beauftragt wird. Penalierte
        Upstreams (Verbindungsfehler/Stall) werden uebersprungen; sind ALLE
        penaliert, waehlt der zweite Durchgang trotzdem — sonst Start-Deadlock
        bei Einzel-Upstream + Penalty. req.tried_upstreams werden nie erneut
        zugeteilt (hat schon abgelehnt).

        skip_chat_upstreams: wenn True, werden Upstreams mit allow_chat=true
        uebersprungen (IDLE_HOLD-Fall: CHAT-freie Upstreams koennen CODING
        bedienen, waehrend CHAT-Upstreams in der Ruhephase sind)."""
        ups = config.UPSTREAMS
        tried = req.tried_upstreams if req is not None else set()
        # CHAT-Diskriminierung (allow_chat, 2026-10-23): ein CHAT-Request darf
        # nur an Upstreams, die das per Config erlauben (allow_chat != False).
        # RESEARCH/CODING sind davon unberuehrt. Gilt in allen Zweigen
        # (Requeue-Bindung, Client-Affinity, Load-Balancing, Fallback).
        is_chat = req is not None and req.priority == config.CHAT_PRIO

        def eff_slots(i: int) -> int:
            """Kapazitaet fuer DIESEN Request: CHAT sieht alle slots,
            RESEARCH/CODING nur slots - chat_reserve (Nov 2026)."""
            u = ups[i]
            return u.slots if is_chat else max(0, u.slots - u.chat_reserve)

        def chat_ok(i: int) -> bool:
            if skip_chat_upstreams and ups[i].allow_chat:
                return False
            return not is_chat or ups[i].allow_chat

        def ctx_ok(i: int) -> bool:
            """Kontext-Fenster (Nov 2026): Upstreams mit konfiguriertem
            max_context, das die geschaetzte Prompt-Laenge (req.est_tokens)
            unterschreitet, werden uebersprungen (statt 400
            context_length_exceeded / PROVIDER-ERR beim Riesen-Prompt).
            max_context=0 = unbekannt -> erlaubt (abwaertskompatibel)."""
            m = ups[i].max_context
            if not m:
                return True
            return req is None or req.est_tokens <= m

        counts = [0] * len(ups)
        for r in self.active:
            if r.upstream_idx is not None:
                counts[r.upstream_idx] += 1
        max_depth = max((u.slots for u in ups if u.active), default=0)
        # NEU (Prefill-Cache-Bindung, 2026-10-23): ein REQUEUED Request ist an
        # seinen früheren Upstream GEBUNDEN, weil dort der conversation-cache
        # (Strata --conversation-cache-slots) den Prefill-Zustand hält. Er
        # startet NUR dort, wo er vorher lief; ein anderer Upstream müsste den
        # Prompt komplett neu prefillen. Ist der gebundene Upstream voll,
        # liefert die Funktion None -> der Request wartet in der Queue, bis
        # der Slot frei ist (KEIN Failover auf andere Upstreams). Gilt nur für
        # Requests, die abgebrochen und requeued wurden (upstream_idx gesetzt,
        # nicht in tried): frische Requests (upstream_idx=None) und Rejections
        # (Upstream in tried, der abgelehnt hat) failovern wie bisher. Ein
        # inaktiver gebundener Upstream ist nicht bindbar -> Failover, sonst
        # Start-Deadlock.
        if req is not None and req.upstream_idx is not None:
            i = req.upstream_idx
            # Fix Nov 2026: die Bindung respektiert Penalties. Ein STALL
            # bestraft den Upstream (strata.penalize) -> Bindung ist gebrochen,
            # der Request failt auf ein gesundes Upstream. Ohne dieses
            # Detail haette die Bindung einen stallenden Request sofort wieder
            # auf denselben stallenden Upstream zurueckgesetzt (Client-Hang,
            # gemessen im loadbalance-Test P4). Preempt/Idle-Requeues ohne
            # Penalty bleiben wie gewollt angebunden (Prefill-Cache).
            if (0 <= i < len(ups) and i not in tried
                    and self._upstream_ok(i) and chat_ok(i)
                    and ctx_ok(i)
                    and not self.strata.is_penalized(i)):
                return i if counts[i] < eff_slots(i) else None
        # NEU (Client-Affinity, 2026-10-23): neue/laufende Requests bevorzugen
        # den preferred Upstream des Clients (stabiler Hash), dort liegt dessen
        # conversation-cache (Prefill). Ist der preferred Upstream voll,
        # ungesund (per /health) oder abgelehnt (tried) -> Fallback auf normales
        # Load-Balancing (weiter unten). So verteilen sich Prefills über die
        # Upstreams, und continued Conversations (gleicher Client, gleiche
        # Konversation) reuse den Cache.
        if req is not None and req.client:
            pref = self._preferred_upstream(req.client)
            if (pref is not None and pref not in tried
                    and self._upstream_ok(pref) and chat_ok(pref)
                    and ctx_ok(pref)):
                if counts[pref] < eff_slots(pref):
                    return pref
                elif (config.STRICT_CLIENT_AFFINITY
                      and req.client in config.CLIENT_UPSTREAM_PREFERENCES):
                    # Capacity-Engpass beim präferierten Upstream: im nächsten
                    # Tick erneut versuchen statt auf einen fremden Upstream zu
                    # bouncen. Grund: Conversation-Caches sind upstream-lokal —
                    # ein Bounce zahlt am nächsten Turn Cold-Prefill (gemessen:
                    # NInfer-TTFT 60-90s bei 13-22k Prompt), und der Rückweg
                    # verliert denselben Cache. Warten kostet nur die laufende
                    # Decode-Zeit des belegten Slots. Gilt NUR bei expliziter
                    # Präferenzliste und NUR bei vollem Slot — kranker oder
                    # penalisieter Upstream fällt oben durch _upstream_ok weg
                    # -> regulärer Fallback bleibt erhalten.
                    # NEU (2026-11-13, Nutzer-Ziel): Overflow INNERHALB der
                    # expliziten Liste — ist ein weiterer Listeneintrag gesund
                    # und hat Kapazität, wird er genommen (primär voll ->
                    # Overflow-Upstream übernimmt), statt blind zu warten.
                    # Warten bleibt die Regel, wenn die Liste nur den einen
                    # Eintrag hat (Einzelpunkt-Listen = bisheriges Verhalten,
                    # z.B. hermes). Fremde Upstreams außerhalb der Liste
                    # bleiben tabu (Cache-Bounce-Schutz bleibt bestehen).
                    for url in config.CLIENT_UPSTREAM_PREFERENCES[req.client]:
                        for j, u in enumerate(ups):
                            if (u.active and u.url == url and j != pref
                                    and j not in tried and counts[j] < eff_slots(j)
                                    and self._upstream_ok(j) and chat_ok(j)
                                    and ctx_ok(j)
                                    and not self.strata.is_penalized(j)):
                                return j
                    return None
        # Load-Balancing: ZUERST gesunde Upstreams (per /health), dann — als
        # Fallback, wenn KEINER gesund ist — alle aktiven. So entsteht bei
        # Totalausfall kein Start-Deadlock.
        for health_ok in (True, False):
            for penalized_ok in (False, True):
                for i, u in enumerate(ups):
                    if not u.active or i in tried or not chat_ok(i) or not ctx_ok(i):
                        continue
                    if health_ok and not self._upstream_ok(i):
                        continue  # ungesund -> erst im 2. Durchgang
                    for depth in range(1, eff_slots(i) + 1):
                        if counts[i] < depth and (
                                penalized_ok or not self.strata.is_penalized(i)):
                            return i
        # Alle freien Upstreams bereits versucht (Requeue-Fall): wieder frei
        # waehlen — run() lehnt intern nicht erneut ab und liefert die letzte
        # Ablehnung an den Client.
        if req is not None and tried:
            for i, u in enumerate(ups):
                if not u.active or not chat_ok(i) or not ctx_ok(i):
                    continue
                for depth in range(1, eff_slots(i) + 1):
                    if counts[i] < depth:
                        return i
        return None

    def _highest_pending(self) -> int | None:
        """Höchste in der Queue wartende Priorität (kleinste Zahl) oder None."""
        pending = [r.priority for r in self.q.pending()]
        return min(pending) if pending else None

    def _pending_can_start_now(self, head: QueuedRequest) -> bool:
        """Könnte der Queue-Kopf bereits in DIESER Sekunde starten (Schritt-2-
        Bedingungen von unten, ohne zu starten)? True heisst: es ist kein
        Freischaufeln noetig — der Wartende findet selbst einen Slot.

        Kern der Slot-Frei-Regel (Nov 2026): Preemption war als Notfall-Ventil
        fuer "Hoeherer wartet, aber alle Slots voll" gemeint. Ohne diesen Check
        aetzte der Takt (2 s) bei jedem Chat die laufende Prefill-Belegschaft
        weg, obwohl freie Slots vorhanden waren (gemessen 21.11.: 25 Aborts in
        10 min, jeweils 200-800 s Prefill-Arbeit vernichtet)."""
        if head.dropped:
            return True  # wird in Schritt 2 nur entfernt — kein Opfer noetig
        idx = self._pick_upstream(head)
        if idx is None:
            return False
        if head.priority == config.CHAT_PRIO:
            return True
        # Nicht-CHAT: Schritt 2 laesst ihn nur, wenn kein CHAT VOR ihm wartet
        # und IDLE_HOLD/Upstream-Regeln den gewaehlten Slot freigeben.
        if self.q.has_priority(config.CHAT_PRIO):
            return False
        if not config.UPSTREAMS[idx].allow_chat:
            return True
        if self._low_can_start(head):
            return True
        # Gewaehltes Upstream CHAT-blockiert: Schritt 2 nimmt die Alternative.
        return self._pick_upstream(head, skip_chat_upstreams=True) is not None

    # ---- Lifecycle -----------------------------------------------------
    def start(self) -> None:
        self._loop = asyncio.create_task(self._run_loop())

    async def stop(self) -> None:
        if self._loop:
            self._loop.cancel()

    # ---- Hauptschleife -------------------------------------------------
    async def _run_loop(self) -> None:
        while True:
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # Schleife darf nie sterben
                log.exception("tick error: %s", exc)
            await asyncio.sleep(config.METRICS_POLL_S)

    def _abortable(self, req: QueuedRequest) -> bool:
        """Abort nur für streaming, im Prefill, nicht bereits durchgereicht."""
        return (req.priority > config.CHAT_PRIO
                and req.stream
                and not req.gate.is_set())

    def _low_can_start(self, head: QueuedRequest) -> bool:
        """Darf ein CODING/RESEARCH (nicht-CHAT) jetzt starten?

        Neue Regel: Requeue nach Preemption unterliegt derselben 120s(IDLE_HOLD)-Ruhe
        wie ein frischer CODING. Ein fuer CHAT freigeraeumter Slot geht ZUERST an einen
        wartenden CHAT, nicht sofort zurueck an den abgebrochenen CODING. Der Requeue
        liegt dank front=True als erster in der Queue und startet, sobald die Ruhe um ist.

        IDLE_HOLD zaehlt seit dem CHAT-ENDE (last_high wird in _run beim Abschluss
        gesetzt, nicht beim Enqueue). Zusaetzliche Sperre: solange EIN CHAT aktiv
        laeuft, startet kein CODING/RESEARCH auf freie Slots — der laufende CHAT
        blockiert neue Belegungen bis zu seinem Abschluss + Ruhezeit.
        """
        now = time.monotonic()
        if any(r.priority == config.CHAT_PRIO for r in self.active):
            return False  # CHAT laeuft noch -> keine neuen LOW/MID-Starts
        return (now - self.last_high) >= config.IDLE_HOLD_S

    async def _tick(self) -> None:
        now = time.monotonic()

        # -1) /health-Check vor jeder Zuweisung: downe Upstreams erkennen und
        #     ueberspringen. Laeuft parallel, kurzes Timeout; das Ergebnis
        #     gilt fuer alle Zuweisungen dieses Ticks.
        await self._refresh_health()

        # 0) Kein einziges Upstream aktiv: Fail-fast fuer alle Wartenden
        #    (sonst wuerden Clients bis MAX_CLIENT_HOLD im Hold haengen).
        if self.q and not any(u.active for u in config.UPSTREAMS):
            while len(self.q):
                req = self.q.pop()
                if req is None:
                    break
                req.state = "DONE"
                self.stats["errors"] += 1
                log.error("FAIL-FAST seq=%s: kein aktives Upstream konfiguriert",
                          req.seq)
                if req.stream:
                    req.gate.set()
                    req.chunks.put_nowait(ERROR_SENTINEL)
                elif req.completed and not req.completed.done():
                    req.completed.set_exception(
                        Exception("kein aktives Upstream konfiguriert"))
            return

        # 1) Bei 2 laufenden LOW/MID + wartendem HÖHEREN: einen Slot freischaufeln.
        #    Opfer-Auswahl unter den abbrechbaren aktiven Requests: der mit dem
        #    MINIMALSTEN Prefill-Fortschritt, wenn dessen Fortschritt unter der
        #    Abort-Schwelle liegt. Nur EIN Opfer (der andere Slot läuft weiter).
        abortable = [r for r in self.active if self._abortable(r)]
        # Live-Metrik PRO Upstream pollen (nur jene mit aktiven Requests):
        # Gate-Öffnung und Opfer-Fortschritt beziehen sich auf DIE Engine,
        # auf der der Request laeuft — nicht auf einen globalen Durchschnitt.
        lives = await self._lives() if self.active else {}
        for req in self.active:
            live = lives.get(req.upstream_idx) or {}
            phase = live.get("phase")
            is_ninfer = bool(live.get("ninfer"))
            # Gate-Regel:
            # - Strata (mit phase-Info): oeffnen sobald nicht mehr im Prefill.
            # - NInfer (keine Per-Request-Phase): oeffnen, sobald kein parallel
            #   laufender Prefill existiert (phase != reading). Der Decoder-
            #   Fall (Phase reading ABER dieser Request liefert Tokens) wird
            #   vom GATE-OPEN (tokens)-Pfad im Stream-Reader abgedeckt — das
            #   hier ist nur der Fallback, damit ohne Tokens (z.B. Fehler)
            #   nicht ewig im Hold gehangen wird. Kein Zeit-Fenster mehr:
            #   Prefill-Fortschritt zaehlt nicht als Alter, nur die Aktivitaet.
            gate_open = False
            if not lives.get(req.upstream_idx):
                gate_open = True  # keine Metrik -> nicht im Hold halten (Fix Okt 2026)
            elif not is_ninfer:
                gate_open = bool(phase and phase != "reading the prompt")
            else:
                gate_open = not phase or phase != "reading the prompt"
            if req.stream and not req.gate.is_set() and gate_open:
                req.gate.set()
                log.info("GATE-OPEN (gen) seq=%s prio=%s",
                         req.seq, self._prio_name(req.priority))
            if self._abortable(req):
                if phase == "reading the prompt":
                    req._live_meta = dict(
                        phase=phase, read=live.get("prompt_read"),
                        total=live.get("prompt_total"),
                        elapsed=live.get("elapsed_s"),
                        rate=live.get("prefill_tok_s_mean"),
                        ninfer=is_ninfer)
                else:
                    req._live_meta = None

        higher_pending = self._highest_pending()
        # Nur abbrechen, wenn ein HÖHERER (numerisch kleiner) als ein laufender
        # Request wartet. Wenn keiner wartet: nie abbrechen.
        # Slot-Frei-Regel (Nov 2026): findet der hoechstprioritaere Wartende
        # bereits jetzt einen freien Slot (Start in Schritt 2 dieses Ticks),
        # ist Freischaufeln reine Zerstoerung von Prefill-Arbeit -> Preemption
        # bleibt dem echten Engpass vorbehalten.
        if higher_pending is not None:
            head = self.q.peek()
            if (head is not None and head.priority == higher_pending
                    and self._pending_can_start_now(head)):
                higher_pending = None
        victim_candidate = None
        victim_ratio = None
        for req in abortable:
            if higher_pending is None or higher_pending >= req.priority:
                continue  # kein höherer wartet für diese Prio -> kein Opfer
            # Abort-Cooldown: ein kürzlich requeued Request darf eine Weile
            # laufen, sonst re-abortiert er sofort (Schleife + Render-Hang).
            if time.monotonic() - req.last_abort_at < config.ABORT_COOLDOWN_S:
                continue
            meta = getattr(req, "_live_meta", None)
            if meta and meta["phase"] == "reading the prompt" \
                    and meta["read"] is not None and meta["total"]:
                rate = meta["rate"] or 530.0
                elapsed = meta["elapsed"] or 0
                expected = (meta["total"] / rate) if rate else 0
                ratio = (elapsed / expected) if expected > 0 else 0.0
                # Präzisierung des Users: der am wenigsten fortgeschrittene
                # (unter der Schwelle) weicht.
                under = expected <= 0 or ratio < config.PREFILL_ABORT_THRESHOLD
                if under and (victim_ratio is None or ratio < victim_ratio):
                    victim_candidate, victim_ratio = req, ratio
            elif victim_candidate is None:
                # Metrik nicht (mehr) in Lesephase erreichbar (NInfer-Fall):
                # als Fallback den ältesten abbrechbaren nehmen. Statt eines
                # Zeit-Fensters (Alter) entscheidet die PROMETHEUS-PREFILL-
                # AKTIVITAET: nur wenn die Engine gerade einen Prefill macht
                # (phase == "reading the prompt", prompt_tokens_seconds > 0)
                # ist der Request zerreißbar — egal wie alt. Im reinen Decode
                # (pps == 0) wird nichts angetastet, sonst verfällt laufende
                # Decode-Arbeit. Ein bereits decodierender Request hat zudem
                # sein Gate offen und ist gar nicht erst _abortable.
                if meta and meta.get("ninfer"):
                    if meta.get("phase") != "reading the prompt":
                        continue  # kein Prefill aktiv -> nicht zerreißen
                victim_candidate = req
        if victim_candidate is not None:
            log.info("ABORT-TRIGGER seq=%s prio=%s prefill_ratio=%.2f "
                     "(Schwelle %.2f) -> %s wartet, Slot frei",
                     victim_candidate.seq,
                     self._prio_name(victim_candidate.priority),
                     victim_ratio if victim_ratio is not None else -1,
                     config.PREFILL_ABORT_THRESHOLD,
                     self._prio_name(higher_pending) if higher_pending is not None else "-")
            task = self.run_tasks.get(victim_candidate.seq)
            if task:
                task.cancel()
            return

        # 2) Start-Entscheidung: solange ein Upstream-Slot frei ist und die
        #    Queue Kandidaten hat (Zuteilung: Tiefe zuerst, siehe _pick_upstream).
        while len(self.q):
            head = self.q.peek()
            if head is None:
                break
            if head.dropped:
                self.q.pop()
                self.stats["dropped"] += 1
                log.info("DROPPED (pre-start) seq=%s -> nie gesendet", head.seq)
                continue
            # Kein Starvation/AGING-Mechanismus (Entscheidung 2026-10-23):
            # ein CODING, der abgebrochen wurde, geht per Requeue (front=True)
            # an die Queue-Spitze zurueck und startet, sobald seine Sperren
            # (kein CHAT aktiv + IDLE_HOLD ab CHAT-Ende) freigegeben sind. Er
            # bleibt CODING und damit sooft abortierbar, wie ein CHAT ihn
            # trifft — solange er sich noch im Prefill befindet (Gate zu).
            # Ab dem ersten echten Decode-Token schuetzt ihn das Token-Gate
            # dauerhaft (kein Abort mehr, Analyse 2026-10-23).
            if head.priority == config.CHAT_PRIO:
                idx = self._pick_upstream(head)
                if idx is None:
                    break
                self._start(self.q.pop(), idx)
            elif not self.q.has_priority(config.CHAT_PRIO):
                idx = self._pick_upstream(head)
                if idx is None:
                    break
                # IDLE_HOLD (per-Upstream, 2026-10-25): blockiert nur
                # CHAT-fähige Upstreams (allow_chat=true). Pure-CODING-
                # Upstreams (z.B. :1236) sind von CHAT-Last auf anderen
                # Upstreams unberührt und können sofort starten.
                if (config.UPSTREAMS[idx].allow_chat
                        and not self._low_can_start(head)):
                    # Gewähltes Upstream ist CHAT-blockiert →
                    # non-CHAT-Alternative suchen.
                    alt = self._pick_upstream(head,
                                              skip_chat_upstreams=True)
                    if alt is None:
                        break
                    idx = alt
                log.info("deferred %s seq=%s gestartet nach %s%s",
                         self._prio_name(head.priority), head.seq,
                         f"{now - self.last_high:.0f}s Ruhe"
                         if self.last_high else "kein Chat je",
                         " (requeue)" if head.last_abort_at else "")
                self._start(self.q.pop(), idx)

    async def _lives(self) -> dict:
        """Live-Metriken pro Upstream-Index (nur Upstreams mit aktiven Requests).

        Zwei Quellen: Strata liefert JSON mit `live`-Block; NInfer liefert auf
        /metrics Prometheus-Text. Fuer NInfer wird die Phase aus den Gauges
        abgeleitet: laeuft ein Prefill (requests_processing>=1 und
        prompt_tokens_seconds>0 und predicted_tokens_seconds==0) -> phase
        "reading the prompt" (Gate bleibt zu, abortbar); sonst "answering"
        (Gate oeffnen, nicht abortbar). read/total bleiben None -> die
        Opfer-Auswahl faellt auf den vorhandenen Fallback (aeltester
        abbrechbarer, nur wenn ein hoeherer wartet; ABORT_COOLDOWN schuetzt
        vor Re-Abort-Schleifen)."""
        idxs = {r.upstream_idx for r in self.active
                if r.upstream_idx is not None}
        out = {}
        for i in sorted(idxs):
            m = await self.strata.get_json_at(i, "/metrics")
            if isinstance(m, dict) and "live" in m:
                out[i] = m["live"]
            elif isinstance(m, dict) and "llamacpp:requests_processing" in m:
                out[i] = self._ninfer_live(m)
        return out

    @staticmethod
    def _ninfer_live(prom: dict) -> dict:
        """NInfer-Prometheus-Gauges -> live-Dict.

        Die Einzel-Phase eines Requests ist aus den GLOBALEN Counters nicht
        sauber ableitbar (2-Slot-Betrieb: paralleler Decode anderer Requests
        wuerde tgs>0 liefern, waehrend DIESER Request prefillt). Deshalb:
        solange Prefill-Aktivitaet (`prompt_tokens_seconds > 0`) existiert,
        gilt phase="reading the prompt" (Gate zu, abortbar); nur bei reinem
        Decode-Idle (pps==0) "answering". Die Opfer-Auswahl entscheidet
        allein anhand dieser Prefill-Aktivitaet (kein Alter-Fenster); ein
        Decoder, dessen Gate durch echte Tokens schon offen ist, ist gar
        nicht erst _abortable."""
        pps = prom.get("llamacpp:prompt_tokens_seconds", 0) or 0
        tgs = prom.get("llamacpp:predicted_tokens_seconds", 0) or 0
        phase = ("reading the prompt" if pps > 0 else "answering")
        return {"phase": phase,
                "prompt_read": None, "prompt_total": None,
                "elapsed_s": None,
                "prefill_tok_s_mean": pps or None,
                "ninfer": True,
                "tokens_predicted_seconds": tgs}

    def _start(self, req: QueuedRequest, upstream_idx: int) -> None:
        req.state = "RUNNING"
        req.upstream_idx = upstream_idx
        self.active.append(req)
        self.stats["started"] += 1
        if req.priority == config.CHAT_PRIO:
            req.gate.set()  # CHAT wird nie abgebrochen -> sofort durchreichen
        elif req.last_abort_at:
            # Requeue nach Prioritäts-Abort: Gate BEWUSST geschlossen lassen.
            # Der Client-Stream haengt weiter im HOLD (Keepalive-Ping); das
            # Token-Gate im Stream-Reader oeffnet es erst beim ersten echten
            # Decode-Token (GATE-OPEN tokens). Bis dahin bleibt der Request
            # abortbar — exakt das Nutzermodell (2026-10-23): ein CODING kann
            # beliebig oft von CHATs verdrängt werden, solange er im Prefill
            # steckt; ab dem ersten Token ist er geschützt. Ein sofortiges
            # gate.set() hier wuerde ihn fuer _abortable unsichtbar machen
            # (unendlich viele Aborts waeren unmöglich, der Requeue laege
            # fest).
            log.info("RE-QUEUED seq=%s startet erneut, Gate bleibt zu bis Decode",
                     req.seq)
        task = asyncio.create_task(self._run(req))
        self.run_tasks[req.seq] = task
        log.info("START prio=%s seq=%s waited=%.1fs slots=%d/%d upstream=%s%s",
                 self._prio_name(req.priority), req.seq, req.waited(),
                 len(self.active),
                 sum(u.slots for u in config.UPSTREAMS),
                 config.UPSTREAMS[upstream_idx].url,
                 f" client={req.client}" if req.client else "")

    async def _run(self, req: QueuedRequest) -> None:
        outcome = await self.strata.run(req)
        if req in self.active:
            self.active.remove(req)
        self.run_tasks.pop(req.seq, None)
        # IDLE_HOLD ab CHAT-Ende: last_high erst beim tatsaechlichen Abschluss
        # eines CHAT setzen (nicht beim Enqueue). Requeue/Abort zaehlt nicht
        # (Request laeuft weiter bzw. verfaellt), done/error = CHAT vorbei.
        if req.priority == config.CHAT_PRIO and outcome in ("done", "error"):
            self.last_high = time.monotonic()
        if outcome == "aborted":
            if req.dropped:
                req.state = "DONE"
                self.stats["dropped"] += 1
                return
            req.state = "HOLDING"
            req.stalled = False   # Stall-Guard: frisch beim naechsten Anlauf messen
            req.last_abort_at = time.monotonic()  # Abort-Cooldown setzen
            self.stats["aborted"] += 1
            req.requeued.set()
            self.q.push(req, front=config.REQUEUE_AT_FRONT)
            if req.stream:
                req.chunks.put_nowait(ABORTED_SENTINEL)
        elif outcome == "requeue":
            # Upstream hat abgelehnt (HTTP>=400): zurueck in die Queue, ein
            # anderes Upstream/slot versucht es. tried_upstreams (pro Request)
            # verhindert, dass dasselbe Upstream erneut versucht wird; haben
            # alle abgelehnt, liefert run() 'error' mit der letzten Ablehnung.
            if req.dropped:
                req.state = "DONE"
                self.stats["dropped"] += 1
                return
            req.state = "HOLDING"
            req.last_abort_at = time.monotonic()  # Requeue startet sofort neu
            self.stats["requeued"] += 1
            req.requeued.set()
            self.q.push(req, front=True)
            if req.stream:
                req.chunks.put_nowait(ABORTED_SENTINEL)
            log.info("REQUEUE-REJECT seq=%s -> anderes Upstream/slot versucht",
                     req.seq)
        elif outcome == "done":
            req.state = "DONE"
            self.stats["done"] += 1
            if req.stream:
                # Stream-Ende sicherstellen: falls der Request so schnell fertig
                # war, dass der Scheduler die answering-Phase nie sah (Poll-Fenster
                # übersprungen), öffne das Gate und lege den SENTINEL ab, damit der
                # noch im Hold hängende Client-Stream sauber endet statt "zu hängen".
                if not req.gate.is_set():
                    req.gate.set()
                req.chunks.put_nowait(SENTINEL)
            elif req.completed and not req.completed.done():
                req.completed.set_result(req.result)
        else:  # error
            req.state = "DONE"
            self.stats["errors"] += 1
            if not req.stream and req.completed and not req.completed.done():
                req.completed.set_exception(
                    req.error or RuntimeError("upstream error"))

    # ---- Client ist weg -------------------------------------------------
    def client_gone(self, req: QueuedRequest) -> None:
        req.dropped = True
        if self.q.remove(req):
            self.stats["dropped"] += 1
            log.info("DROPPED (queue) seq=%s", req.seq)
            return
        if req in self.active:
            log.info("DROPPED (running) seq=%s -> Upstream schließen", req.seq)
            task = self.run_tasks.get(req.seq)
            if task:
                task.cancel()

    def snapshot(self) -> dict:
        now = time.monotonic()
        chat_run = [r for r in self.active if r.priority == config.CHAT_PRIO]
        rem = None
        if chat_run:
            lock_state = "chat_running"
        elif self.last_high:
            r = config.IDLE_HOLD_S - (now - self.last_high)
            if r > 0:
                lock_state, rem = "cooldown", round(r, 1)
            else:
                lock_state, rem = "none", None
        else:
            lock_state = "none"
        return {
            "chat_lock": {
                "state": lock_state,
                "remaining_s": rem,
                "idle_hold_s": config.IDLE_HOLD_S,
                "running_chat": [r.seq for r in chat_run],
                "applies_to": "upstreams mit allow_chat=true",
            },
            "running": [{
                "seq": r.seq,
                "prio": self._prio_name(r.priority),
                "state": r.state,
                "gate_open": r.gate.is_set(),
                "upstream": (config.UPSTREAMS[r.upstream_idx].url
                             if r.upstream_idx is not None else None),
                "client": r.client or None,
            } for r in self.active],
            "queued": len(self.q),
            "slots_total": sum(u.slots for u in config.UPSTREAMS),
            "upstream_load": [
                {"url": u.url, "slots": u.slots, "active": u.active,
                 "allow_chat": u.allow_chat, "chat_reserve": u.chat_reserve,
                 "active_requests": sum(1 for r in self.active if r.upstream_idx == i),
                 "penalized": self.strata.is_penalized(i)}
                for i, u in enumerate(config.UPSTREAMS)],
            "last_high_age_s": round(time.monotonic() - self.last_high, 1)
                              if self.last_high else None,
            "stats": self.stats,
        }