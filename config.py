"""Parameter-Sektion 5.3 — alle Werte über PROXY_* Env übersteuerbar.

Zusätzlich (Okt 2026): optionale JSON-Config-Datei (Pfad via PROXY_CONFIG,
Default: proxy_config.json neben proxy.py). Inhalt:

  {
    "upstreams": [
      {"url": "http://host:1238", "api_token": "***", "model": "echtes-modell"},
      ...  # beliebig viele; Reihenfolge = Failover-Ring (primär zuerst)
    ],
    "downstream_tokens": [
      {"name": "openwebui", "token": "***"},   # benannt -> Logs/Nachvollziehbarkeit
      ...
    ]
  }

- `api_token leer/fehlend  -> KEIN Authorization-Header zu diesem Upstream.
- model leer/fehlend      -> PROXY_REAL_MODEL für dieses Upstream.
- downstream_tokens leer  -> Auth deaktiviert (waertskompatibel).
- downstream_allow_empty=true (Root-Key, Default false) -> KEINEN/leeren
  Authorization-Header durchlassen, obwohl Tokens definiert sind. FALSCHE
  Tokens werden trotzdem als 401 abgelehnt. Uebergangsmodus: Clients ohne
  Token koennen verbinden, Token-Schutz bleibt fuer authentisierte. Env:
  PROXY_DOWNSTREAM_ALLOW_EMPTY (nur Env-Modus).
- Die Datei gewinnt gegen die Env-Variablen; ohne Datei gilt wie bisher
  PROXY_UPSTREAM / PROXY_UPSTREAM_FALLBACK / PROXY_UPSTREAM_TOKEN* /
  PROXY_API_TOKENS.
- Load-Balancing (Okt 2026): pro Upstream konfigurierbare "slots". Der Scheduler
  fuellt zuerst Slot #1 ALLER Upstreams, dann Slot #2 aller usw. (Tiefe zuerst).
  In Config-Datei-Modus ist die Gesamtkapazitaet = Summe aller slots;
  PROXY_MAX_UPSTREAM_SLOTS gilt nur im Env-Modus (pro Upstream).
"""
import json
import os
from dataclasses import dataclass


def _f(name: str, default: str) -> float:
    return float(os.getenv(name, default))


@dataclass
class Upstream:
    url: str
    token: str = ""   # API-Token fuer dieses Upstream (leer = kein Auth-Header)
    model: str = ""   # echtes Modell-ID am Upstream (leer = REAL_MODEL)
    slots: int = 1    # parallele Requests, die DIESES Upstream bedienen darf
    active: bool = True  # False -> Upstream wird NIE genutzt (hartes Aus)
    # allow_chat: False -> DIESES Upstream bekommt KEINE CHAT-Requests
    # (prio CHAT), nur RESEARCH/CODING. Default True (abwaertskompatibel).
    # Dient z.B. dazu, interaktive CHATs von grossen Engines fernzuhalten.
    allow_chat: bool = True
    # default_max_tokens: fehlt im Client-Body sowohl max_tokens als auch
    # max_completion_tokens, injiziert der Proxy DIESEN Wert (0 = aus).
    # Wichtig z.B. bei Reasoning-Upstreams (OpenRouter qwen3.8-flash): ohne
    # Limit frisst das Reasoning das Output-Budget (content null / Kosten).
    default_max_tokens: int = 0
    # chat_reserve: N Slots auf DIESEM Upstream sind exclusiv fuer CHAT-Requests
    # (prio CHAT). RESEARCH/CODING sehen nur slots - chat_reserve Kapazitaet.
    # Default 0 = altes Verhalten (alle Slots fuer alle). Ueberlebt CODING-
    # Floods: interaktive CHATs starten sofort, ohne auf Preemption zu warten.
    chat_reserve: int = 0
    # health_path: Pfad fuer den Health-Probe des Schedulers (Default "/health").
    # Fern-Upstreams ohne /health-Endpoint (z.B. OpenRouter -> 404) sonst
    # staendig als DOWN eingestuft. Ueblicher Wert fuer OpenAI-kompatible APIs:
    # "/v1/models".
    health_path: str = "/health"
    # max_context: Token-Kontextfenster DIESES Upstreams (0 = unbekannt/keine
    # Pruefung). Der Scheduler schickt Requests, deren geschaetzte Laenge
    # (est_tokens, chars/3) dieses Limit uebersteigt, NICHT an dieses Upstream
    # (Nov 2026: Swift lehnt >max_context mit 400 context_length_exceeded ab,
    # llama-dflash crasht bei Megaprefill -> Requeue-Schleife + DROPPED).
    # 0 = altes Verhalten (immer erlaubt).
    max_context: int = 0
    # reasoning_effort: Denk-Level, das der Proxy fuer DIESES Upstream setzt,
    # wenn der Client keines vorgibt ("" = aus, Upstream-Default gilt).
    # Qwen3.8-Flash-Next kennt nur low/medium/xhigh (Default xhigh) — ohne
    # diesen Wert rechnet der Upstream immer im teuersten Modus.
    # Client gewinnt: eigener reasoning_effort / reasoning.effort /
    # chat_template_kwargs mit enable_thinking oder reasoning_effort wird
    # NICHT ueberschrieben.
    reasoning_effort: str = ""


# Parallele Upstream-Slots (seit Okt 2026): die Strata-Engine dekodiert mit
# --parallel/--batch N mehrere Konversationen gleichzeitig. Der Scheduler darf
# dann bis zu N aktive Upstream-Requests halten (statt genau 1). Default 1
# (= bisheriges Verhalten, serialisiert).
# SEMANTIK (Okt 2026, Load-Balancing): in Env-Modus gilt MAX_UPSTREAM_SLOTS PRO
# Upstream (single-Upstream-Setup = altes Global-Verhalten). In Config-Datei-
# Modus wird MAX_UPSTREAM_SLOTS IGNORIERT: die Kapazitaet kommt pro Upstream
# aus "slots" in der Datei, Gesamt-Kapazitaet = Summe aller slots.
MAX_UPSTREAM_SLOTS = int(os.getenv("PROXY_MAX_UPSTREAM_SLOTS", "1"))


CONFIG_PATH = os.getenv(
    "PROXY_CONFIG",
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "proxy_config.json"))

CFG = None
CFG_ERROR = ""
if os.path.isfile(CONFIG_PATH):
    try:
        with open(CONFIG_PATH, encoding="utf-8") as fh:
            CFG = json.load(fh)
    except Exception as exc:  # kaputte Datei: laut melden, Env-Modus uebernimmt
        CFG_ERROR = f"CONFIG-READ-FEHLER {CONFIG_PATH}: {exc}"

LISTEN_PORT = int(os.getenv("PROXY_PORT", "1240"))
REAL_MODEL = os.getenv("PROXY_REAL_MODEL", "REPLACE_WITH_UPSTREAM_MODEL_ID")

# ---- Upstreams (beliebig viele; Datei > Env) -------------------------------
if isinstance(CFG, dict) and isinstance(CFG.get("upstreams"), list) and CFG["upstreams"]:
    def _slots_of(u) -> int:
        try:
            return max(1, int(u.get("slots", 1) or 1))
        except (TypeError, ValueError):
            return 1

    def _active_of(u) -> bool:
        v = u.get("active", True)
        if isinstance(v, str):
            return v.strip().lower() not in ("0", "false", "nein", "off")
        return bool(v)

    def _dmt_of(u) -> int:
        try:
            return max(0, int(u.get("default_max_tokens", 0) or 0))
        except (TypeError, ValueError):
            return 0

    def _allow_chat_of(u) -> bool:
        v = u.get("allow_chat", True)
        if isinstance(v, str):
            return v.strip().lower() not in ("0", "false", "nein", "off")
        return bool(v)

    def _reserve_of(u) -> int:
        try:
            r = max(0, int(u.get("chat_reserve", 0) or 0))
        except (TypeError, ValueError):
            r = 0
        return min(r, _slots_of(u))

    def _max_ctx_of(u) -> int:
        try:
            return max(0, int(u.get("max_context", 0) or 0))
        except (TypeError, ValueError):
            return 0

    def _re_of(u) -> str:
        v = str(u.get("reasoning_effort", "") or "").strip().lower()
        return v if v in ("none", "off", "low", "medium", "high", "xhigh") else ""

    UPSTREAMS = [Upstream(url=str(u.get("url", "")).strip(),
                          token=str(u.get("api_token", "") or "").strip(),
                          model=str(u.get("model", "") or "").strip(),
                          slots=_slots_of(u),
                          active=_active_of(u),
                          allow_chat=_allow_chat_of(u),
                          default_max_tokens=_dmt_of(u),
                          chat_reserve=_reserve_of(u),
                          health_path=str(u.get("health_path", "/health") or "/health"),
                          max_context=_max_ctx_of(u),
                          reasoning_effort=_re_of(u))
                 for u in CFG["upstreams"] if str(u.get("url", "")).strip()]
else:
    # Env-Modus (waertskompatibel): PROXY_UPSTREAM (primaer) +
    # PROXY_UPSTREAM_FALLBACK (komma-getrennt); Tokens analog:
    # PROXY_UPSTREAM_TOKEN + PROXY_UPSTREAM_TOKEN_FALLBACK (komma-getrennt,
    # gleiche Reihenfolge; fehlende Positionen = kein Token).
    # Slots pro Upstream = MAX_UPSTREAM_SLOTS (single-Upstream = altes Verhalten).
    _urls = [os.getenv("PROXY_UPSTREAM", "http://127.0.0.1:1238").strip()]
    _urls += [u.strip() for u in os.getenv("PROXY_UPSTREAM_FALLBACK", "").split(",")
              if u.strip()]
    _toks = [os.getenv("PROXY_UPSTREAM_TOKEN", "").strip()]
    _toks += [t.strip() for t in os.getenv("PROXY_UPSTREAM_TOKEN_FALLBACK", "").split(",")
              if t.strip()]
    _toks += [""] * len(_urls)
    UPSTREAMS = [Upstream(url=u, token=t, slots=MAX_UPSTREAM_SLOTS)
                 for u, t in zip(_urls, _toks)]

# Abgeleitete Listen (Kompatibilität/Diagnose):
UPSTREAM_URLS = [u.url for u in UPSTREAMS]
UPSTREAM_TOKENS = [u.token for u in UPSTREAMS]

# ---- Downstream-Tokens (benannt; Datei > Env) ------------------------------
# DOWNSTREAM_TOKENS: token -> name (Name erscheint in Logs: client=<name>)
if isinstance(CFG, dict) and isinstance(CFG.get("downstream_tokens"), list):
    DOWNSTREAM_TOKENS = {}
    for e in CFG["downstream_tokens"]:
        tok = str(e.get("token", "") or "").strip()
        if tok:
            DOWNSTREAM_TOKENS[tok] = str(e.get("name") or "unnamed")
else:
    _env_toks = [t.strip() for t in os.getenv("PROXY_API_TOKENS", "").split(",")
                 if t.strip()]
    DOWNSTREAM_TOKENS = {t: f"env{i + 1}" for i, t in enumerate(_env_toks)}
API_TOKENS = list(DOWNSTREAM_TOKENS)  # Leere Liste = Downstream-Auth aus

# downstream_allow_empty (Config-Datei, Root-Key) oder Env
# PROXY_DOWNSTREAM_ALLOW_EMPTY: fehlende/leere Authorization wird durchgelassen,
# egal ob Tokens definiert sind. FALSCHE Tokens werden weiterhin als 401
# abgelehnt. Uebergangsmodus: Clients ohne Token koennen sich verbinden, der
# Token-Schutz bleibt fuer die erreichbar, die sich authentisieren.
ALLOW_EMPTY_ENV = os.getenv("PROXY_DOWNSTREAM_ALLOW_EMPTY", "").strip().lower()
if cfg := (CFG if isinstance(CFG, dict) else None):
    DOWNSTREAM_ALLOW_EMPTY = bool(cfg.get("downstream_allow_empty", False))
else:
    DOWNSTREAM_ALLOW_EMPTY = ALLOW_EMPTY_ENV in ("1", "true", "ja", "on")

# ---- Client-Upstream-Präferenzen (explizit, Okt 2026) ----------------------
# Mapping Client-Name -> Liste bevorzugter Upstream-URLs (in Prioritätsreihenfolge).
# Ein Client mit expliziter Präferenz wird ZUERST an die erste passende aktive
# Upstream-URL aus der Liste geroutet; ist die voll/ungesund -> Fallback auf
# normales Load-Balancing (Hash-Affinity + Upstream-Priorität).
# Beispiel: {"hermes": ["http://192.0.2.9:1238"]} -> Hermes bevorzugt Strata.
CLIENT_UPSTREAM_PREFERENCES: dict[str, list[str]] = {}
if isinstance(CFG, dict) and isinstance(CFG.get("client_upstream_preferences"), dict):
    for _cn, _urls in CFG["client_upstream_preferences"].items():
        if isinstance(_urls, list):
            CLIENT_UPSTREAM_PREFERENCES[str(_cn)] = [str(u).strip() for u in _urls if str(u).strip()]

IDLE_HOLD_S = _f("PROXY_IDLE_HOLD_S", "120")          # Ruhe nach letztem Chat, bevor LOW startet
# Preempt-Schwelle für Prioritäts-Abort: ein laufender LOW/MID-Request wird
# nur abgebrochen, wenn sein Prefill-Fortschritt < diese Zahl ist.
# 0.75 (Produktiv seit Okt 2026): checkpoints alle 16K -> Requeue resumt vom
# Cache, daher CHAT schnell den Slot übernehmen lassen. 0 = nie abbrechen.
PREFILL_ABORT_THRESHOLD = _f("PROXY_PREFILL_ABORT", "0.85")
METRICS_POLL_S = _f("PROXY_METRICS_POLL_S", "2")
MAX_CLIENT_HOLD_S = _f("PROXY_MAX_CLIENT_HOLD_S", "86400")  # 24h: CODINGs warten CHAT-Intervalle ab (30-60 min) sicher mit
CLIENT_HEARTBEAT_S = _f("PROXY_CLIENT_HEARTBEAT_S", "15")
REQUEUE_AT_FRONT = os.getenv("PROXY_REQUEUE_AT_FRONT", "1") == "1"
# Strenge Client-Affinität: Clients mit expliziter Präferenzliste (config)
# warten bei vollem präferiertem Upstream im Queue-Tick, statt auf andere
# Upstreams zu bouncen (Conversation-Cache bleibt upstream-lokal warm).
STRICT_CLIENT_AFFINITY = os.getenv("PROXY_STRICT_AFFINITY", "1") == "1"
# Stall-Guard: wenn ein laufender Upstream-Stream X Sekunden lang KEINE Bytes liefert,
# wird der Request selbst-initiiert abgebrochen + requeued + einmal Failover (harte
# Notbremse gegen Prefill-Hang am einzigen Slot). Default 900s = deutlich OBEN der max.
# legitimen Prefill-Stille (Strata-Prefills dauern 7-12 min ohne Bytes); weit unter der
# beobachteten Hyper-Stagnation (88+ min).
STALL_S = _f("PROXY_STALL_S", "900")  # 0 = Guard deaktiviert
# Down-Detection (2026-10-23): ein In-Flight-Request, der auf einem Upstream
# laeuft, das unerwartet down geht, bleibt sonst ewig hängen (keine Bytes).
# Nach DOWN_DETECT_S ohne weitere Aktivität + Nicht-Antwort auf /health wird
# genau DIESER Request requeued und auf einen anderen Upstream geroutet.
# Deutlich kürzer als STALL_S (900s), weil ein downer Upstream sofort erkannt
# wird (per /health), während ein Prefill-Hang legitimerweise lange dauern kann.
# 0 = Down-Detection deaktiviert.
DOWN_DETECT_S = _f("PROXY_DOWN_DETECT_S", "30")
# (MAX_UPSTREAM_SLOTS wird weiter OBEN vor den Upstreams geparst, siehe dort.)
# Abort-Cooldown: nach einem Prioritäts-Abort darf ein requeued Request diese
# Zeit lang NICHT erneut abgebrochen werden. Verhindert die Abort-Requeue-
# Schleife (aborten -> sofort neu starten -> wieder unter Schwelle auftreffen)
# und gibt dem Requeue Zeit, über die Prefill-Schwelle zu kommen.
ABORT_COOLDOWN_S = _f("PROXY_ABORT_COOLDOWN_S", "20")
CHAT_SUFFIX = "-CHAT"
RESEARCH_SUFFIX = "-RESEARCH"
CODING_SUFFIX = "-CODING"

# Drei Prioritätsstufen: CHAT(0) erste Reihe, RESEARCH(1) darunter, CODING(2) nur Rest.
CHAT_PRIO, RESEARCH_PRIO, CODING_PRIO = 0, 1, 2

# ---- Client-Prioritäten (explizit, Nov 2026) -------------------------------
# Mapping Client-Name -> Prioritätsstufe; überstimmt die Modell-Suffix-Regel.
# Zweck: interaktiven Clients (OWM) systemweit den Vortritt vor agentischen
# Bursts (Hermes) zu geben, ohne den Modellnamen in jedem Agent-Profil zu
# ändern. CHAT-Clients springen vor wartende RESEARCH/CODING-Requests,
# preemptieren deren frühes Prefill (PROXY_PREFILL_ABORT) und starten erst
# nicht, während ein CHAT läuft (_low_can_start).
CLIENT_PRIORITIES: dict[str, int] = {}
if isinstance(CFG, dict) and isinstance(CFG.get("client_priorities"), dict):
    _PRIO_MAP = {"CHAT": CHAT_PRIO, "RESEARCH": RESEARCH_PRIO, "CODING": CODING_PRIO}
    for _cn, _pr in CFG["client_priorities"].items():
        _v = _PRIO_MAP.get(str(_pr).strip().upper())
        if _v is not None:
            CLIENT_PRIORITIES[str(_cn)] = _v
