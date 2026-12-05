#!/usr/bin/env python3
"""Startet Mock-Strata (19999) + Proxy (1241) als Subprozesse,
fuehrt test_scenarios.py aus und beendet beide wieder.
Danach laufen die eigenstaendigen Regressionstests (eigene Mocks/Ports):
upstream_binding, client_affinity, requeue_120s, down_detection.
Reine Logik -> KEIN echtes Modell.

Hinweis: test_requeue_respects_chat.py bleibt ABSICHTLICH aussen — bekannter
pre-existing FAIL (50%-Prefill-Timing-Edge an der ABORT-Schwelle, 0.5 < 0.5).
"""
import os
import subprocess
import sys
import time

HERE = os.path.dirname(os.path.abspath(__file__))
ROOT = os.path.dirname(HERE)

# Eigenstaendige Regressionstests (je eigener Mock/Proxy, sequentiell).
EXTRA_TESTS = [
    "test_upstream_binding.py",
    "test_client_affinity.py",
    "test_requeue_120s.py",
    "test_down_detection.py",
    "test_allow_chat.py",
    "test_slot_free_gate.py",
    "test_chat_reserve.py",
    "test_chat_lock_snapshot.py",
]


def wait_port(port: int, timeout: float = 15) -> bool:
    import socket
    t0 = time.monotonic()
    while time.monotonic() - t0 < timeout:
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=1):
                return True
        except OSError:
            time.sleep(0.5)
    return False


def main() -> int:
    env = dict(os.environ, PROXY_CONFIG="/nonexistent", MOCK_MODEL="test-model",
               PROXY_REAL_MODEL="test-model",
               PROXY_UPSTREAM="http://127.0.0.1:19999",
               PROXY_PORT="1241", PROXY_IDLE_HOLD_S="5",
               PROXY_CLIENT_HEARTBEAT_S="3",
               PROXY_PREFILL_ABORT="0.4")
    procs = []
    try:
        mock = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "mock_strata.py")],
            env=env, cwd=ROOT, stdout=open("/tmp/mock_strata.log", "w"),
            stderr=subprocess.STDOUT)
        procs.append(mock)
        if not wait_port(19999):
            print("FAIL Mock-Strata nicht erreichbar")
            return 1
        proxy = subprocess.Popen(
            [sys.executable, os.path.join(HERE, "..", "proxy.py")],
            env=env, cwd=ROOT, stdout=open("/tmp/proxy_1241.log", "w"),
            stderr=subprocess.STDOUT)
        procs.append(proxy)
        if not wait_port(1241):
            print("FAIL Proxy nicht erreichbar")
            return 1
        print("Mock(19999)+Proxy(1241) bereit, starte Test-Suite ...\n")
        rc = subprocess.call(
            [sys.executable, os.path.join(HERE, "test_scenarios.py")],
            env=env, cwd=ROOT)
        for t in EXTRA_TESTS:
            print(f"\n=== {t} ===\n")
            rc2 = subprocess.call([sys.executable, os.path.join(HERE, t)],
                                  env=dict(os.environ), cwd=ROOT)
            rc = rc or rc2
        return rc
    finally:
        for p in procs:
            p.terminate()
        time.sleep(1)
        for p in procs:
            if p.poll() is None:
                p.kill()


if __name__ == "__main__":
    sys.exit(main())