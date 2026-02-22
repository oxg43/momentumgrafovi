"""
Lokalni server za praćenje utakmice - služi HTML i proxy-a SofaScore API.
Pokreni: python server.py
Otvori: http://localhost:8080
Zahtjevi: pip install curl_cffi
"""

import http.server
import json
import os
import time
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from curl_cffi import requests as cffi_requests

MATCH_ID = "15554664"
PORT = 8080

# ── Cache ──
_cache = {}          # key -> {data, ts}
_cache_lock = threading.Lock()
GRAPH_TTL = 120      # sekundi (grafovi se mijenjaju sporo)
LIVE_TTL = 15        # sekundi


_MISS = object()  # sentinel za "nema u cacheu"


def _get_cached(key, ttl):
    with _cache_lock:
        c = _cache.get(key)
        if c and time.time() - c["ts"] < ttl:
            return c["data"]
    return _MISS


def _set_cached(key, data):
    with _cache_lock:
        _cache[key] = {"data": data, "ts": time.time()}


def fetch_live_events():
    """Dohvati live evente (s cache-om i retry)."""
    cached = _get_cached("live_events", LIVE_TTL)
    if cached is not _MISS:
        return cached

    url = "https://api.sofascore.com/api/v1/sport/football/events/live"
    for attempt in range(3):
        try:
            r = cffi_requests.get(url, impersonate="chrome", timeout=12)
            if r.status_code == 200 and len(r.content) > 100:
                _set_cached("live_events", r.content)
                return r.content
        except Exception:
            pass
        time.sleep(1 + attempt)

    # Ako sve propadne, vrati stari cache čak i ako je expired
    with _cache_lock:
        c = _cache.get("live_events")
        if c:
            return c["data"]
    return None


def fetch_graph(event_id):
    """Dohvati graph za jedan event (s cache-om)."""
    key = f"graph_{event_id}"
    cached = _get_cached(key, GRAPH_TTL)
    if cached is not _MISS:
        return event_id, cached

    try:
        url = f"https://api.sofascore.com/api/v1/event/{event_id}/graph"
        r = cffi_requests.get(url, impersonate="chrome", timeout=5)
        if r.status_code == 200:
            data = r.json()
            if data and data.get("graphPoints"):
                _set_cached(key, data)
                return event_id, data
            # Prazan odgovor
            _set_cached(key, None)
            return event_id, None
        if r.status_code == 404:
            # Definitivno nema grafa - cache dugo
            _set_cached(key, None)
            return event_id, None
        # 403/429/5xx = rate limit ili server error - NE cache-iraj
        return event_id, None
    except Exception:
        # Timeout/network error - ne cache-iraj
        return event_id, None


class ProxyHandler(http.server.SimpleHTTPRequestHandler):
    def do_GET(self):
        if self.path.startswith("/api/batch/graphs?ids="):
            self.batch_graphs()
        elif self.path.startswith("/api/"):
            self.proxy_sofascore()
        else:
            super().do_GET()

    def batch_graphs(self):
        """Dohvati grafove za više utakmica odjednom (paralelno)."""
        try:
            qs = self.path.split("ids=", 1)[1]
            ids = [s.strip() for s in qs.split(",") if s.strip()]
        except Exception:
            ids = []

        results = {}
        with ThreadPoolExecutor(max_workers=10) as pool:
            futures = {pool.submit(fetch_graph, eid): eid for eid in ids}
            for f in as_completed(futures):
                eid, data = f.result()
                if data is not None:
                    results[eid] = data

        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(json.dumps(results).encode())

    def proxy_sofascore(self):
        api_path = self.path[5:]  # strip '/api/'

        # Cached live events
        if api_path == "sport/football/events/live":
            data = fetch_live_events()
            if data:
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Access-Control-Allow-Origin", "*")
                self.end_headers()
                self.wfile.write(data)
                return

        url = f"https://api.sofascore.com/api/v1/{api_path}"

        try:
            r = cffi_requests.get(url, impersonate="chrome", timeout=12)
            self.send_response(r.status_code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Access-Control-Allow-Origin", "*")
            self.end_headers()
            self.wfile.write(r.content)
        except Exception as e:
            self.send_response(500)
            self.send_header("Content-Type", "application/json")
            self.end_headers()
            self.wfile.write(json.dumps({"error": str(e)}).encode())

    def log_message(self, format, *args):
        pass

if __name__ == "__main__":
    os.chdir(os.path.dirname(os.path.abspath(__file__)))

    class ThreadedServer(http.server.ThreadingHTTPServer):
        daemon_threads = True

    server = ThreadedServer(("", PORT), ProxyHandler)
    print(f"Server pokrenut na http://localhost:{PORT}")
    print(f"Praćenje utakmice ID: {MATCH_ID}")
    print("Ctrl+C za zaustavljanje")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServer zaustavljen.")
