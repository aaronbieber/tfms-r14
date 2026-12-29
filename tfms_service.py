#!/usr/bin/env python3
"""TFMS R14 flight-plan service: consume the SWIM queue into a per-flight SQLite table and
answer route lookups over HTTP on the LAN.

    GET /lookup?acid=SWA938   best current flight for that callsign (JSON; 404 if none).
                              Origin and destination are always IATA codes (null if the airport has none).
    GET /health               counters and message age

One row per flight (key: flightRef, present on every message). Raw messages are NOT kept.
Messages are acknowledged only after their batch is committed (updates are idempotent, so a
redelivery after a crash is harmless). Settings come from the environment or .env.
"""
import json, os, sys, sqlite3, threading, time, datetime, logging
import xml.etree.ElementTree as ET
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import airports

log = logging.getLogger("tfms")
HERE = os.path.dirname(os.path.abspath(__file__))
AIRPORTS_CSV = os.environ.get("TFMS_AIRPORTS", os.path.join(HERE, "data", "airports.csv"))
TABLES = ({}, {})  # filled at start-up from the OurAirports csv
DB_PATH = os.environ.get("TFMS_DB", os.path.join(HERE, "data", "flights.db"))
PORT = int(os.environ.get("TFMS_PORT", "8099"))
KEEP_HOURS = float(os.environ.get("TFMS_KEEP_HOURS", "36"))
KEEP_PER_ACID = int(os.environ.get("TFMS_KEEP_PER_ACID", "2"))  # newest flights kept per callsign
BATCH_MAX, BATCH_SECONDS = 200, 1.0
SCHEDULED_HORIZON_S = 3600  # an undeparted flight counts only if it leaves within this long

SCHEMA = """
CREATE TABLE IF NOT EXISTS flights (
  flight_ref TEXT PRIMARY KEY, acid TEXT NOT NULL, dep TEXT, arr TEXT, gufi TEXT, igtd TEXT,
  etd TEXT, etd_actual INTEGER DEFAULT 0, eta TEXT, eta_actual INTEGER DEFAULT 0,
  aircraft_type TEXT, category TEXT, user_category TEXT, cancelled INTEGER DEFAULT 0,
  lat REAL, lon REAL, alt_fl INTEGER, speed_kt INTEGER, pos_ts TEXT,
  first_seen REAL, last_seen REAL);
CREATE INDEX IF NOT EXISTS flights_acid ON flights(acid);
CREATE INDEX IF NOT EXISTS flights_seen ON flights(last_seen);
"""


def load_env():
    p = os.path.join(HERE, ".env")
    if os.path.exists(p):
        for line in open(p):
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                k, v = line.split("=", 1)
                os.environ.setdefault(k.strip(), v.strip())


def tag(e):
    return e.tag.rsplit("}", 1)[-1]


def dms(e):
    try:
        v = int(e.get("degrees")) + int(e.get("minutes")) / 60 + int(e.get("seconds")) / 3600
        return -v if e.get("direction") in ("SOUTH", "WEST") else v
    except (TypeError, ValueError):
        return None


def parse(payload):
    """Yield one dict per fltdMessage in a message payload."""
    root = ET.fromstring(payload)
    for m in root.iter():
        if tag(m) != "fltdMessage" or not m.get("flightRef") or not m.get("acid"):
            continue
        d = {"flight_ref": m.get("flightRef"), "acid": m.get("acid"), "dep": m.get("depArpt") or None,
             "arr": m.get("arrArpt") or None, "msg_type": m.get("msgType")}
        lat = lon = None
        for e in m.iter():
            t = tag(e)
            if t == "gufi" and e.text: d["gufi"] = e.text.strip()
            elif t == "igtd" and e.text: d["igtd"] = e.text.strip()
            elif t == "qualifiedAircraftId":
                d["category"] = e.get("aircraftCategory"); d["user_category"] = e.get("userCategory")
            elif t == "etd" and e.get("timeValue"):
                d["etd"] = e.get("timeValue"); d["etd_actual"] = int(e.get("etdType") == "ACTUAL")
            elif t == "eta" and e.get("timeValue"):
                d["eta"] = e.get("timeValue"); d["eta_actual"] = int(e.get("etaType") == "ACTUAL")
            elif t == "flightAircraftSpecs" and e.text and e.text.strip(): d["aircraft_type"] = e.text.strip()
            elif t == "latitudeDMS": lat = dms(e)
            elif t == "longitudeDMS": lon = dms(e)
            elif t == "speed" and tag(m[0]) == "trackInformation" and e.text:
                try: d["speed_kt"] = int(e.text)
                except ValueError: pass
            elif t == "simpleAltitude" and m.get("msgType") == "trackInformation" and e.text:
                try: d["alt_fl"] = int(e.text)
                except ValueError: pass
            elif t == "timeAtPosition" and e.text: d["pos_ts"] = e.text.strip()
        if m.get("msgType") == "trackInformation" and lat is not None and lon is not None:
            d["lat"], d["lon"] = lat, lon
        if m.get("msgType") == "flightPlanCancellation": d["cancelled"] = 1
        yield d


FIELDS = ("acid", "dep", "arr", "gufi", "igtd", "etd", "etd_actual", "eta", "eta_actual", "aircraft_type",
          "category", "user_category", "cancelled", "lat", "lon", "alt_fl", "speed_kt", "pos_ts")


def upsert(con, d, now):
    sets = [f for f in FIELDS if f in d and d[f] is not None]
    cols = ["flight_ref"] + sets + ["first_seen", "last_seen"]
    vals = [d["flight_ref"]] + [d[f] for f in sets] + [now, now]
    upd = ", ".join("%s=excluded.%s" % (f, f) for f in sets + ["last_seen"])
    con.execute("INSERT INTO flights(%s) VALUES(%s) ON CONFLICT(flight_ref) DO UPDATE SET %s"
                % (",".join(cols), ",".join("?" * len(cols)), upd), vals)


def prune(con, now):
    """Drop flights not seen for KEEP_HOURS, then keep only the newest KEEP_PER_ACID per callsign."""
    con.execute("DELETE FROM flights WHERE last_seen < ?", (now - KEEP_HOURS * 3600,))
    con.execute("DELETE FROM flights WHERE flight_ref IN (SELECT flight_ref FROM ("
                "SELECT flight_ref, ROW_NUMBER() OVER (PARTITION BY acid ORDER BY last_seen DESC, first_seen DESC) AS rn "
                "FROM flights) WHERE rn > ?)", (KEEP_PER_ACID,))


STATS = {"messages": 0, "events": 0, "parse_errors": 0, "last_msg": 0.0, "started": time.time()}


def consume(con):
    from solace.messaging.messaging_service import MessagingService
    from solace.messaging.config.transport_security_strategy import TLS
    from solace.messaging.resources.queue import Queue
    e = os.environ
    props = {"solace.messaging.transport.host": e["SOLACE_HOST"],
             "solace.messaging.service.vpn-name": e["SOLACE_VPN"],
             "solace.messaging.authentication.scheme.basic.username": e["SOLACE_USERNAME"],
             "solace.messaging.authentication.scheme.basic.password": e["SOLACE_PASSWORD"],
             "solace.messaging.service.reconnection-strategy.max-attempts": "-1"}
    tls = TLS.create().with_certificate_validation(True, True, "/etc/ssl/certs")
    service = MessagingService.builder().from_properties(props).with_transport_security_strategy(tls).build()
    service.connect()
    rcv = (service.create_persistent_message_receiver_builder().with_message_client_acknowledgement()
           .build(Queue.durable_exclusive_queue(e["SOLACE_QUEUE"])))
    rcv.start()
    log.info("connected and bound to the queue")
    batch, t0, last_prune = [], time.time(), 0.0
    while True:
        msg = rcv.receive_message(500)
        if msg is not None:
            payload = msg.get_payload_as_bytes() or (msg.get_payload_as_string() or "").encode()
            batch.append((msg, payload))
        if batch and (len(batch) >= BATCH_MAX or time.time() - t0 >= BATCH_SECONDS):
            now = time.time()
            for _, payload in batch:
                try:
                    for d in parse(payload):
                        upsert(con, d, now); STATS["events"] += 1
                except ET.ParseError:
                    STATS["parse_errors"] += 1
            if now - last_prune > 3600:
                prune(con, now); last_prune = now
            con.commit()                      # data is safe on disk ...
            for m, _ in batch: rcv.ack(m)     # ... only then acknowledge
            STATS["messages"] += len(batch); STATS["last_msg"] = now
            batch, t0 = [], time.time()
        elif not batch:
            t0 = time.time()


# --- lookup ---------------------------------------------------------------

def iso(s):
    try: return datetime.datetime.strptime(s, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc).timestamp()
    except (TypeError, ValueError): return None


def lookup(con, acid, now=None):
    """The flight that is most likely in the air now under this callsign."""
    now = now or time.time()
    rows = con.execute("SELECT * FROM flights WHERE acid=? AND cancelled=0 AND last_seen > ?",
                       (acid.upper(), now - 12 * 3600)).fetchall()
    best, best_key = None, None
    for r in rows:
        pos = iso(r["pos_ts"]); etd = iso(r["etd"]); eta = iso(r["eta"]) ; igtd = iso(r["igtd"])
        arrived = bool(r["eta_actual"])
        if arrived: continue
        tracked = pos is not None and now - pos < 600
        departed = bool(r["etd_actual"]) or tracked
        if not departed:
            # Not departed and not tracked: only plausible if it is due to leave about now. A plane
            # in the air must not be given tomorrow's flight with the same callsign.
            due = etd or igtd
            if due is None or due > now + SCHEDULED_HORIZON_S:
                continue
        # rank: tracked now > departed > scheduled soon; newer position first
        key = (2 if tracked else 1 if departed else 0, pos or 0, -abs((etd or igtd or now) - now))
        if best_key is None or key > best_key: best, best_key = r, key
    if best is None: return None
    r = best
    etd, eta, pos = iso(r["etd"]), iso(r["eta"]), iso(r["pos_ts"])
    prog = None
    if etd and eta and eta > etd and (r["etd_actual"] or pos):
        prog = round(min(1.0, max(0.0, (now - etd) / (eta - etd))), 3)
    state = "tracked" if pos and now - pos < 600 else "departed" if r["etd_actual"] else "scheduled"
    o, d = airports.to_iata(TABLES, r["dep"]), airports.to_iata(TABLES, r["arr"])
    # Always IATA: origin and destination are IATA codes, or null when the airport has none
    # (small fields). The feed's own codes (ICAO or FAA identifiers) are kept in *_feed_code.
    return {"acid": r["acid"], "origin": o, "destination": d, "iata_complete": bool(o and d),
            "origin_feed_code": r["dep"], "destination_feed_code": r["arr"], "state": state,
            "aircraft_type": r["aircraft_type"], "etd": r["etd"], "etd_actual": bool(r["etd_actual"]),
            "eta": r["eta"], "progress_time_based": prog,
            "position": {"lat": r["lat"], "lon": r["lon"], "alt_fl": r["alt_fl"], "speed_kt": r["speed_kt"],
                         "age_s": round(now - pos) if pos else None},
            "flight_ref": r["flight_ref"]}


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a): pass

    def send(self, code, obj):
        body = json.dumps(obj).encode()
        self.send_response(code); self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body))); self.end_headers(); self.wfile.write(body)

    def do_GET(self):
        u = urlparse(self.path)
        con = sqlite3.connect(DB_PATH, timeout=10); con.row_factory = sqlite3.Row
        try:
            if u.path == "/health":
                n = con.execute("SELECT count(*) FROM flights").fetchone()[0]
                age = time.time() - STATS["last_msg"] if STATS["last_msg"] else None
                ok = age is not None and age < 120
                self.send(200 if ok else 503, {"ok": ok, "flights": n, "last_message_age_s": age and round(age),
                                               "messages": STATS["messages"], "events": STATS["events"],
                                               "parse_errors": STATS["parse_errors"],
                                               "uptime_s": round(time.time() - STATS["started"])})
            elif u.path == "/lookup":
                acid = (parse_qs(u.query).get("acid") or [""])[0].strip()
                r = lookup(con, acid) if acid else None
                self.send(200, r) if r else self.send(404, {"error": "no current flight", "acid": acid})
            else:
                self.send(404, {"error": "not found"})
        finally:
            con.close()


def main():
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    load_env()
    os.makedirs(os.path.dirname(DB_PATH), exist_ok=True)
    con = sqlite3.connect(DB_PATH, timeout=30)
    con.execute("PRAGMA journal_mode=WAL"); con.execute("PRAGMA synchronous=NORMAL")
    con.executescript(SCHEMA)
    global TABLES
    if os.path.exists(AIRPORTS_CSV):
        TABLES = airports.build(AIRPORTS_CSV)
        log.info("airport table loaded: %d ICAO-style keys, %d FAA identifiers", len(TABLES[0]), len(TABLES[1]))
    else:
        log.error("airport table %s missing: lookups will return null IATA codes", AIRPORTS_CSV)
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log.info("lookup server on port %d, database %s", PORT, DB_PATH)
    while True:
        try:
            consume(con)
        except Exception as ex:               # reconnect after any failure
            log.error("consumer failed: %s; retrying in 20 s", type(ex).__name__)
            time.sleep(20)


if __name__ == "__main__":
    main()
