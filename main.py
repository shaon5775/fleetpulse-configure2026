"""FleetPulse service. One image, four roles chosen by the ROLE env var:

  ROLE=producer  - simulated EV delivery fleet -> TELEMETRY_TOPIC            (Condense custom INPUT connector)
  ROLE=detector  - TELEMETRY_TOPIC -> safety / health rules -> EVENTS_TOPIC   (Condense custom TRANSFORM)
  ROLE=scorer    - EVENTS_TOPIC (+TELEMETRY_TOPIC) -> driver scores -> SCORES_TOPIC, plus the live
                   dispatcher dashboard on PORT                              (Condense custom TRANSFORM)
  ROLE=offline   - everything in one process without Kafka (local demo / judges' quick look)

All Kafka settings come from environment variables (no secrets in code):
  KAFKA_BOOTSTRAP, KAFKA_USERNAME, KAFKA_PASSWORD, KAFKA_SECURITY_PROTOCOL (default auto),
  KAFKA_SASL_MECHANISM (default auto), TOPIC_PREFIX (default shaon5775_),
  TELEMETRY_TOPIC / EVENTS_TOPIC / SCORES_TOPIC (default <prefix>telemetry / events / scores),
  GROUP_ID, PORT (8080), SIM_VEHICLES (10), SIM_INTERVAL_MS (1000).
"""
from __future__ import annotations

import json
import os
import signal
import sys
import threading
import time
from collections import Counter, deque
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from fleetpulse import Detector, FleetSim, Scorer, normalise

ENV = os.environ.get
PREFIX = ENV("TOPIC_PREFIX", "shaon5775_")
TELEMETRY_TOPIC = ENV("TELEMETRY_TOPIC") or PREFIX + "telemetry"
EVENTS_TOPIC = ENV("EVENTS_TOPIC") or PREFIX + "events"
SCORES_TOPIC = ENV("SCORES_TOPIC") or PREFIX + "scores"
ROLE = ENV("ROLE", "offline").strip().lower()
PORT = int(ENV("PORT", "8080"))
RUNNING = True


def log(*a):
    print(time.strftime("%H:%M:%S"), f"[{ROLE}]", *a, flush=True)


def _stop(*_):
    global RUNNING
    RUNNING = False


signal.signal(signal.SIGTERM, _stop)
signal.signal(signal.SIGINT, _stop)


# ---------------------------------------------------------------------------
# Kafka helpers (confluent-kafka). Security settings are auto-detected once and reused.
# ---------------------------------------------------------------------------
def kafka_base() -> dict:
    boot = ENV("KAFKA_BOOTSTRAP") or ENV("KAFKA_BOOTSTRAP_SERVERS") or ENV("KAFKA_BROKERS")
    if not boot:
        raise SystemExit("KAFKA_BOOTSTRAP is not set (or use ROLE=offline)")
    conf = {"bootstrap.servers": boot, "client.id": f"fleetpulse-{ROLE}"}
    user, pwd = ENV("KAFKA_USERNAME"), ENV("KAFKA_PASSWORD")
    if not user:
        return conf
    conf.update({"sasl.username": user, "sasl.password": pwd or ""})
    proto = (ENV("KAFKA_SECURITY_PROTOCOL") or "auto").upper()
    mech = (ENV("KAFKA_SASL_MECHANISM") or "auto").upper()
    candidates = [(p, m) for p in (["SASL_PLAINTEXT", "SASL_SSL"] if proto == "AUTO" else [proto])
                  for m in (["SCRAM-SHA-512", "SCRAM-SHA-256", "PLAIN"] if mech == "AUTO" else [mech])]
    if len(candidates) == 1:
        conf.update({"security.protocol": candidates[0][0], "sasl.mechanism": candidates[0][1]})
        return conf
    from confluent_kafka.admin import AdminClient
    for p, m in candidates:
        trial = dict(conf, **{"security.protocol": p, "sasl.mechanism": m})
        try:
            AdminClient(trial).list_topics(timeout=8)
            log(f"kafka auth ok with {p} / {m}")
            return trial
        except Exception as e:  # noqa: BLE001 - try the next combination
            log(f"kafka auth {p}/{m} failed: {str(e)[:120]}")
    raise SystemExit("could not authenticate to Kafka with any protocol/mechanism - check ENVs")


def make_producer(base):
    from confluent_kafka import Producer
    return Producer(dict(base, **{"linger.ms": 50, "acks": "all", "enable.idempotence": False,
                                  "reconnect.backoff.max.ms": 10000}))


def make_consumer(base, topics, group):
    from confluent_kafka import Consumer
    c = Consumer(dict(base, **{"group.id": group, "auto.offset.reset": "latest",
                               "enable.auto.commit": True, "reconnect.backoff.max.ms": 10000}))
    c.subscribe(topics)
    return c


def send(prod, topic, key, obj):
    for attempt in range(5):
        try:
            prod.produce(topic, key=str(key).encode(), value=json.dumps(obj).encode(),
                         on_delivery=_delivery)
            prod.poll(0)
            return
        except BufferError:
            prod.poll(0.5)
        except Exception as e:  # noqa: BLE001
            log("produce error, retrying:", e)
            time.sleep(min(5, 0.5 * 2 ** attempt))


STATS = Counter()


def _delivery(err, msg):
    if err:
        STATS["delivery_errors"] += 1
        if STATS["delivery_errors"] % 50 == 1:
            log("delivery error:", err)
    else:
        STATS["delivered"] += 1


def consume_loop(cons, handle):
    """Poll forever; decode JSON; call handle(topic, obj). Survives broker hiccups."""
    while RUNNING:
        try:
            msg = cons.poll(1.0)
        except Exception as e:  # noqa: BLE001
            log("poll error:", e); time.sleep(2); continue
        if msg is None:
            handle(None, None)
            continue
        if msg.error():
            if STATS["consume_errors"] % 50 == 0:
                log("consume error:", msg.error())
            STATS["consume_errors"] += 1
            continue
        try:
            obj = json.loads(msg.value())
        except (ValueError, TypeError):
            STATS["bad_json"] += 1
            continue
        STATS["consumed"] += 1
        handle(msg.topic(), obj)


# ---------------------------------------------------------------------------
# Shared live state for the dashboard
# ---------------------------------------------------------------------------
class Live:
    def __init__(self):
        self.lock = threading.Lock()
        self.vehicles: dict[str, dict] = {}
        self.events: deque = deque(maxlen=200)
        self.scores: dict[str, dict] = {}
        self.by_rule: Counter = Counter()
        self.msgs = 0
        self.started = time.time()

    def on_telemetry(self, t):
        with self.lock:
            self.msgs += 1
            v = self.vehicles.setdefault(t["vehicle_id"], {"alerts": 0})
            v.update({k: t[k] for k in ("vehicle_id", "driver_id", "lat", "lon", "speed_kmph", "soc_pct",
                                         "battery_temp_c", "ts")})

    def on_event(self, e):
        with self.lock:
            self.events.appendleft(e)
            self.by_rule[e["rule"]] += 1
            v = self.vehicles.setdefault(e["vehicle_id"], {"alerts": 0, "vehicle_id": e["vehicle_id"]})
            v["alerts"] = v.get("alerts", 0) + 1
            v["last_alert"] = e["rule"]
            v["last_severity"] = e["severity"]

    def on_score(self, s):
        with self.lock:
            self.scores[s["driver_id"]] = s

    def snapshot(self):
        with self.lock:
            return {
                "role": ROLE, "uptime_s": int(time.time() - self.started), "messages": self.msgs,
                "topics": {"telemetry": TELEMETRY_TOPIC, "events": EVENTS_TOPIC, "scores": SCORES_TOPIC},
                "vehicles": list(self.vehicles.values()), "events": list(self.events)[:60],
                "scores": sorted(self.scores.values(), key=lambda s: s["score"]),
                "by_rule": dict(self.by_rule), "stats": dict(STATS),
            }


LIVE = Live()
HERE = os.path.dirname(os.path.abspath(__file__))


class Handler(BaseHTTPRequestHandler):
    def log_message(self, *a):  # quiet
        pass

    def _send(self, code, body: bytes, ctype):
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Cache-Control", "no-store")
        self.send_header("Access-Control-Allow-Origin", "*")
        self.end_headers()
        self.wfile.write(body)

    def do_GET(self):
        if self.path.startswith("/api/state"):
            self._send(200, json.dumps(LIVE.snapshot()).encode(), "application/json")
        elif self.path.startswith("/health"):
            self._send(200, b'{"ok":true}', "application/json")
        else:
            with open(os.path.join(HERE, "dashboard.html"), "rb") as f:
                self._send(200, f.read(), "text/html; charset=utf-8")

    def do_POST(self):
        """Optional: accept events/scores pushed by a Condense HTTP output connector."""
        n = int(self.headers.get("Content-Length") or 0)
        try:
            obj = json.loads(self.rfile.read(n) or b"{}")
        except ValueError:
            return self._send(400, b'{"error":"bad json"}', "application/json")
        for o in obj if isinstance(obj, list) else [obj]:
            route(o)
        self._send(200, b'{"ok":true}', "application/json")


def route(o):
    if not isinstance(o, dict):
        return
    if o.get("type") == "event":
        LIVE.on_event(o)
    elif o.get("type") == "score":
        LIVE.on_score(o)
    else:
        t = normalise(o)
        if t:
            LIVE.on_telemetry(t)


def serve_dashboard():
    srv = ThreadingHTTPServer(("0.0.0.0", PORT), Handler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    log(f"dashboard on http://0.0.0.0:{PORT}")


# ---------------------------------------------------------------------------
# Roles
# ---------------------------------------------------------------------------
def role_producer():
    base = kafka_base()
    prod = make_producer(base)
    sim = FleetSim(n=int(ENV("SIM_VEHICLES", "10")))
    interval = int(ENV("SIM_INTERVAL_MS", "1000")) / 1000
    log(f"simulating {len(sim.vans)} vans -> {TELEMETRY_TOPIC} every {interval}s")
    n = 0
    while RUNNING:
        t_start = time.time()
        for raw in sim.step(interval):
            send(prod, TELEMETRY_TOPIC, raw["vehicleId"], raw)
            n += 1
        if n % 600 < len(sim.vans):
            log(f"sent {n} messages, delivered {STATS['delivered']}, errors {STATS['delivery_errors']}")
        time.sleep(max(0.0, interval - (time.time() - t_start)))
    prod.flush(10)


def role_detector():
    base = kafka_base()
    prod = make_producer(base)
    cons = make_consumer(base, [TELEMETRY_TOPIC], ENV("GROUP_ID") or PREFIX + "detector")
    det = Detector()
    last_stale = [time.time()]
    log(f"{TELEMETRY_TOPIC} -> rules -> {EVENTS_TOPIC}")

    def handle(topic, obj):
        if obj is not None:
            t = normalise(obj)
            if t is None:
                STATS["not_telemetry"] += 1
                return
            for ev in det.process(t):
                send(prod, EVENTS_TOPIC, ev["vehicle_id"], ev)
                STATS["events_out"] += 1
                log("EVENT", ev["rule"], ev["vehicle_id"], ev["message"])
        if time.time() - last_stale[0] > 5:
            last_stale[0] = time.time()
            for ev in det.stale(int(time.time() * 1000)):
                send(prod, EVENTS_TOPIC, ev["vehicle_id"], ev)
            prod.poll(0)

    consume_loop(cons, handle)
    cons.close(); prod.flush(10)


def role_scorer():
    base = kafka_base()
    prod = make_producer(base)
    cons = make_consumer(base, [EVENTS_TOPIC, TELEMETRY_TOPIC], ENV("GROUP_ID") or PREFIX + "scorer")
    sc = Scorer()
    serve_dashboard()
    log(f"{EVENTS_TOPIC} -> scores -> {SCORES_TOPIC}; map from {TELEMETRY_TOPIC}")

    def handle(topic, obj):
        if obj is None:
            prod.poll(0)
            return
        if topic == EVENTS_TOPIC and obj.get("type") == "event":
            LIVE.on_event(obj)
            s = sc.apply(obj)
            if s:
                LIVE.on_score(s)
                send(prod, SCORES_TOPIC, s["driver_id"], s)
        else:
            t = normalise(obj)
            if t:
                LIVE.on_telemetry(t)

    consume_loop(cons, handle)
    cons.close(); prod.flush(10)


def role_offline():
    """Whole pipeline in memory (no Kafka): simulator -> detector -> scorer -> dashboard."""
    sim, det, sc = FleetSim(), Detector(), Scorer()
    serve_dashboard()
    log("offline demo (simulated data, no Kafka)")
    while RUNNING:
        for raw in sim.step(1.0):
            t = normalise(raw)
            LIVE.on_telemetry(t)
            for ev in det.process(t):
                LIVE.on_event(ev)
                s = sc.apply(ev)
                if s:
                    LIVE.on_score(s)
        time.sleep(float(ENV("OFFLINE_TICK_S", "1.0")))


if __name__ == "__main__":
    roles = {"producer": role_producer, "detector": role_detector, "scorer": role_scorer,
             "offline": role_offline}
    if ROLE not in roles:
        sys.exit(f"unknown ROLE {ROLE!r}; use one of {sorted(roles)}")
    while True:  # restart the role after unexpected crashes (broker outage etc.)
        try:
            roles[ROLE]()
            break
        except SystemExit:
            raise
        except Exception as e:  # noqa: BLE001
            log("role crashed, restarting in 5s:", repr(e))
            time.sleep(5)
