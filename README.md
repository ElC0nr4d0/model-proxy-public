# Model-Proxy — Priorisierte Request-Queue vor Strata

OpenAI-kompatibler Proxy (Port **1240**), der parallele Anfragen von
OpenWebUI/LibreChat auf einen einzelnen Strata-Slot (Port 1238,
`total_slots: 1`, FIFO) in **drei Prioritätsstufen** führt:
**Chat sofort, Research danach, Coding nur wenn nichts anderes ansteht**.

## Kernverhalten

| Regel | Verhalten |
|---|---|
| Tagging | `model`-Suffix → Prio: `-CHAT`=P0 (sofort), `-RESEARCH`=P1, `-CODING`=P2 (nur Rest); ohne Suffix = CHAT |
| Priorität | P0 CHAT startet immer sofort und wird nie abgebrochen; P1 RESEARCH vor P2 CODING |
| Abort-Hierarchie | CHAT bricht laufenden RESEARCH/CODING im Prefill, RESEARCH bricht CODING (nur **streaming**) |
| Remapping | Upstream sieht immer den echten Strata-Modellnamen |
| Hold | P1/P2 starten erst nach `idle_hold_s` (Default 120 s) Ruhe seit letztem CHAT |
| Abort | höhere Prio während Prefill (nur **streaming**): abbrechbar, solange Prefill-Zeit < 40 % der erwarteten (erwartet = `prompt_total / prefill_tok_s_mean`). Upstream-Disconnect = Strata-Cancel, verdrängter Request zurück an Queue-Anfang |
| Kein Abort | Prefill-Zeit ≥ 40 % der erwarteten oder Generation läuft (`phase != "reading the prompt"`); non-streaming wird nie abgebrochen |
| Aging | P1/P2 wartet > `starvation_s` (1200 s) → wird wie CHAT behandelt |
| Client-Hold | SSE `: ping` alle 15 s; hartes Limit `max_client_hold_s=540` |
| Scheduler | genau 1 aktiver Upstream-Request (Strata hat 1 Slot) |

## Module

```
proxy.py     – aiohttp-Server :1240, Routes /v1/chat/completions, /v1/models, /health, /metrics
queue_.py    – Prioritäts-Heap + Zustandsverwaltung (HOLDING/RUNNING/ABORTED/DONE)
scheduler.py – asyncio-Task: Starts/Abbrüche, pollt /metrics (2 s)
strata.py    – Upstream-Client: streamende Weiterleitung, SSE, Cancel via close
config.py    – alle Parameter, über PROXY_* Env übersteuerbar
```

## Config-Datei (proxy_config.json)

Bevorzugter Weg, Upstreams und Downstream-Tokens zu definieren (Pfad via
`PROXY_CONFIG` Env, Default: `proxy_config.json` neben `proxy.py`;
Vorlage: `proxy_config.example.json`). **Enthält Tokens → nicht committen**
(steht in `.gitignore`).

```json
{
  "upstreams": [
    { "url": "http://10.0.0.1:1238", "api_token": "", "model": "Qwen3.8-Flash-Next-IQ3_S", "slots": 2 },
    { "url": "http://192.0.2.10:1238", "api_token": "secret-fallback", "model": "Qwen3.8-Flash-Next-IQ3_S", "slots": 1 }
  ],
  "downstream_tokens": [
    { "name": "openwebui", "token": "geheim1" },
    { "name": "paperclip-coding", "token": "geheim2" }
  ]
}
```

- **upstreams**: beliebig viele Server. `slots` = wieviele Requests dieses
  Upstream gleichzeitig fahren darf (Default 1; = Engine-`--parallel`).
  **Load-Balancing Tiefe-zuerst**: der Scheduler belegt erst Slot #1 ALLER
  Upstreams (Dateireihenfolge), dann Slot #2 aller usw. Gesamtkapazität =
  Summe aller slots; `PROXY_MAX_UPSTREAM_SLOTS` wird im Datei-Modus ignoriert.
  Verbindungsfehler/Stall → Failover pro Request + kurzzeitige Penalty, der
  defekte Upstream wird bei der Zuteilung übersprungen (Log `penalty:`).
  **Ablehnung (HTTP ≥ 400)** → der Request geht zurück in die Proxy-Queue und
  wird von einem anderen Upstream/slot versucht (Log `REQUEUE-REJECT`); jedes
  Upstream probiert pro Request höchstens einmal, haben alle abgelehnt, kommt
  die letzte Ablehnung beim Client an (kein Endlos-Requeue).
  `active: false` → Upstream hart deaktiviert (nie Zuteilung, nie Failover-Ziel,
  nicht in /v1/models; Default true). Sind alle inaktiv: Fail-fast 503 statt
  endloser Hold.
  `api_token` leer → kein `Authorization: Bearer`-Header an dieses Upstream.
  `model` = echtes Modell-ID an diesem Upstream (leer → `PROXY_REAL_MODEL`);
  Requests werden pro zugewiesenem Upstream remapped.
- **downstream_tokens**: der Proxy akzeptiert nur Requests mit einem dieser
  Tokens (`Authorization: Bearer <token>` oder `X-Api-Key: <token>`), sonst
  401. Der `name` erscheint in den Logs (`ENQUEUE … client=openwebui`,
  `START … client=…`) → Zugriffe sind pro Client nachvollziehbar.
  Leere/fehlende Liste → Auth deaktiviert. `/health` bleibt immer offen.
- **Slots pro Upstream** in der Datei (`slots`, Default 1). Zuteilung
  Tiefe-zuerst über alle Upstreams (siehe oben); Env-Modus: `PROXY_MAX_UPSTREAM_SLOTS`
  gilt pro Upstream (Single-Upstream = altes Verhalten).
- Vorrang: Config-Datei > Env. Ohne Datei gelten die Env-Variablen unten
  (waertskompatibel). Kaputte Datei → Fehler im Log, Env-Modus übernimmt.

## Parameter (Env)

| Env | Default | Bedeutung |
|---|---|---|
| `PROXY_UPSTREAM` | `http://127.0.0.1:1238` | Strata-Base-URL (nur ohne Config-Datei) |
| `PROXY_UPSTREAM_FALLBACK` | – | komma-getrennte Fallback-Upstreams (nur ohne Config-Datei) |
| `PROXY_UPSTREAM_TOKEN` / `PROXY_UPSTREAM_TOKEN_FALLBACK` | – | Upstream-API-Tokens (nur ohne Config-Datei) |
| `PROXY_API_TOKENS` | – | komma-getrennte Downstream-Tokens (nur ohne Config-Datei) |
| `PROXY_CONFIG` | `proxy_config.json` im Repo | Pfad zur Config-Datei |
| `PROXY_PORT` | `1240` | Listen-Port |
| `PROXY_REAL_MODEL` | `REPLACE_WITH_UPSTREAM_MODEL_ID` | Upstream-Modellname |
| `PROXY_IDLE_HOLD_S` | `120` | Ruhe nach letztem Chat, bevor LOW startet |
| `PROXY_PREFILL_ABORT` | `0.4` | Abort-Schwelle: Anteil der erwarteten Prefill-Zeit (reuse-fest) |
| `PROXY_STARVATION_S` | `1200` | Aging |
| `PROXY_METRICS_POLL_S` | `2` | /metrics-Pollintervall |
| `PROXY_MAX_CLIENT_HOLD_S` | `540` | hartes Hold-Limit (< Client-Timeout) |
| `PROXY_CLIENT_HEARTBEAT_S` | `15` | SSE-Ping-Intervall |
| `PROXY_REQUEUE_AT_FRONT` | `1` | abgebrochene LOW wieder an Queue-Anfang |

## Betrieb (systemd-user)

```ini
# ~/.config/systemd/user/model-proxy.service
[Service]
ExecStart=/usr/bin/python3 /pfad/zu/proxy.py
Environment=PROXY_UPSTREAM=http://127.0.0.1:1238
Restart=on-failure
```

`systemctl --user enable --now model-proxy.service` (Linger aktivieren,
damit der Service ohne offene Session läuft).

## OpenWebUI-Anbindung

- Drei Modell-Aliase registrieren (alle Base-URL → Proxy):
  `<Modell>-CHAT` (P0), `<Modell>-RESEARCH` (P1) und `<Modell>-CODING` (P2)
- OWM-Registrierung läuft über die config-Tabelle `openai.api_base_urls`
  (JSON-Array, Werte immer `json.dumps`-encodiert), nicht nur über das Env
- Task- (Research-) Pfad automatisch P1: `task.model.default` → RESEARCH-Alias;
  Coding-/Agent-Pfad → CODING-Alias (P2)
- Non-streaming-Timeouts erhöhen: `AIOHTTP_CLIENT_TIMEOUT=3600`,
  `AIOHTTP_CLIENT_STREAM_IDLE_TIMEOUT=600` (Default 300 s sprengt lange
  Recherche-Prefills)

## Tests

```bash
# Suite (Mock-Strata :19999 + Proxy :1241, reinigt Prozesse selbst):
#   wartet auf Ports, startet Mock+Proxy, läuft test_scenarios.py, räumt auf.
PROXY_REAL_MODEL=test-model python3 tests/run_suite.py
```
Oder manuell: `tests/mock_strata.py` (19999) + Proxy gegen `PROXY_UPSTREAM=
http://127.0.0.1:19999 PROXY_PORT=1241 PROXY_IDLE_HOLD_S=5
PROXY_STARVATION_S=15`, dann `python3 tests/test_scenarios.py`
**20 Checks** (Tagging 3-Prio, Hold, Abort-Hierarchie CHAT>RESEARCH>CODING,
kein Abort >=40 %/Generation, Heartbeats, Disconnect, Requeue-Stream, Aging,
Stats).

Live gegen echtes Strata: `tests/test_live_strata.py` (Szenario C),
`tests/test_live_D.py` (Szenario D). Hinweis: Test-Prompts brauchen
durchgehenden Zufallsinhalt, sonst frisst der KV-Cache der Engine den
Prefill (`reused ≈ 100 %`).

Auth/Config-Datei: `tests/test_auth.py` (8 Checks: Multi-Token, 401,
X-Api-Key, Upstream-Token-Weitergabe, Negativ-Kontrolle) und
`tests/test_config_file.py` (12 Checks: proxy_config.json mit mehreren
Upstreams, Failover, per-Upstream-Modell-Remapping, benannte Tokens mit
`client=`-Log, /v1/models-Aggregation).
Load-Balancing/Aktive-Flag: `tests/test_loadbalance.py` (18 Checks:
Tiefe-zuerst über Upstreams, harte Slot-Grenze, Failover+Penalty,
Stall→Penalty→Neuzuweisung, `active:false` ignoriert, Fail-fast bei allen
inaktiv). Ablehnungs-Requeue: `tests/test_upstream_reject.py` (6 Checks:
HTTP≥400 → Queue → anderes Upstream, Streaming gleicher Weg, begrenzte
Versuche, letzte Ablehnung am Client).

## Produktivsetzung (Stand 17.10.2026, getestet, wartet auf Restart)

`proxy_config.json` (chmod 600, gitignore) liegt im Repo-Root und wird beim
Start automatisch gefunden (Pfad-Override: `PROXY_CONFIG`). Inhalt:

| Upstream | Modell | slots | active |
|---|---|---|---|
| http://192.0.2.10:1238 (Strata, lokal) | Qwen3.8-Flash-Next-IQ3_S | 2 | ja |
| https://openrouter.ai/api (Token aus `api_token`) | qwen/qwen3.8-flash | 2 | ja |
| http://10.0.0.1:1238 (derzeit nicht erreichbar) | Qwen3.8-Flash-Next-IQ3_S | 2 | **nein** |

Downstream-Auth ist AKTIV: 4 benannte Tokens (`hermes`, `openwebui`,
`librechat`, `paperclip`) — Werte in `DOWNSTREAM_TOKENS.txt` (600, gitignore).
`downstream_allow_empty=true` Uebergangsmodus: Clients OHNE Token koennen sich
verbinden, falsche Tokens bleiben 401. `/health` offen, `/metrics` ebenso via
allow_empty zugänglich.

**default_max_tokens (pro Upstream):** Hermes und andere Clients senden teils
KEIN `max_tokens` (per TCP-Mitschnitt auf :1240 belegt, 17.10.2026). Bei
Reasoning-Upstreams (OpenRouter `qwen/qwen3.8-flash`) frisst dann das
Reasoning das Output-Budget (leere Antworten/Kosten). Der Proxy injiziert
daher `default_max_tokens`, wenn der Client weder `max_tokens` noch
`max_completion_tokens` setzt; Client-Werte gewinnen immer, pro-Upstream-
Defaults vermischen sich nicht ueber Failover-Ketten. OpenRouter: 8192,
Strata-Upstreams: 0 (aus, Engine-Defaults).

**Umstellung:** `systemctl --user restart model-proxy` (Env-Variablen in der
Unit bleiben als Fallback erhalten; Datei gewinnt).
**Rollback:** `proxy_config.json` umbenennen + Restart -> Env-Modus ohne Auth.

**Client-Anpassung vor/nur mit dem Restart:**
- Hermes: `profiles/admin/config.yaml` → `api_key: <token hermes>`
- Open WebUI: `OPENAI_API_KEY`-Env (oder Einstellungen → Verbindungen) = `<token openwebui>`
- Paperclip: Provider-Key der Agents = `<token paperclip>`

Getestet mit `tests/test_prod_config.py` (13 Checks gegen ECHTE Upstreams:
OR non-stream/stream + Modell-Mapping, Auth 401/200, LB 2+2 STARTs,
inactive-Upstream wird nie zugeteilt, client-Namen im Log).

## Grenzen (bewusst)

- Kein Multi-Slot, kein Preempting mitten in der Generation
- Prefill-Abort = gesamte Prefill-Arbeit verfällt (kein Persistenz-Cache)
- Non-streaming-Clients mit Wartezeit > Timeout sehen 504 — dokumentierte
  Grenze; Hold-Limit bleibt unter Client-Timeout
- Proxy-Auth optional (Config-Datei `downstream_tokens`): ohne Tokens offen —
  nur im vertrauenswürdigen Netz betreiben; kein Rate-Limiting pro Token
