"""FleetPulse core logic (pure Python, no Kafka): telemetry normalising, safety/health detectors,
driver scores and a demo fleet simulator. Everything here is unit-tested in test_fleetpulse.py.

Written for Configure 2026 (team shaon5775) during the build window.
"""
from __future__ import annotations

import math
import random
import time
from dataclasses import dataclass, field

# ---------------------------------------------------------------------------
# 1. Telemetry normalising
# ---------------------------------------------------------------------------
# Field names differ between data sources (our simulator, the Condense Telematics Data Simulator,
# real trackers). We map every known alias to one canonical name.
ALIASES = {
    "vehicle_id": ["vehicle_id", "vehicleId", "deviceId", "device_id", "imei", "vin", "id", "vehicle"],
    "driver_id": ["driver_id", "driverId", "driver"],
    "ts": ["ts", "timestamp", "time", "eventTime", "event_time", "gpsTime"],
    "lat": ["lat", "latitude", "Latitude"],
    "lon": ["lon", "lng", "longitude", "Longitude"],
    "speed_kmph": ["speed_kmph", "speed", "speedKmph", "vehicleSpeed", "Speed"],
    "soc_pct": ["soc_pct", "soc", "batteryLevel", "battery_level", "fuelLevel", "fuel_level"],
    "battery_temp_c": ["battery_temp_c", "batteryTemp", "battery_temp", "temperature", "engineTemp", "coolantTemp"],
    "ignition": ["ignition", "ignitionOn", "ignition_on", "engineOn"],
    "dtc": ["dtc", "dtcCodes", "faultCodes", "fault_codes", "errorCodes"],
}


def _pick(raw: dict, names: list[str]):
    for n in names:
        if n in raw and raw[n] is not None:
            return raw[n]
    # one level of nesting, e.g. {"gps": {"lat": ..}}
    for v in raw.values():
        if isinstance(v, dict):
            for n in names:
                if n in v and v[n] is not None:
                    return v[n]
    return None


def _num(x, default=None):
    try:
        return float(x)
    except (TypeError, ValueError):
        return default


def to_epoch_ms(x) -> int:
    """Accept epoch seconds, epoch ms or ISO text; return epoch ms (now if unknown)."""
    if x is None:
        return int(time.time() * 1000)
    if isinstance(x, (int, float)):
        return int(x if x > 1e11 else x * 1000)
    s = str(x).strip()
    if s.replace(".", "", 1).isdigit():
        return to_epoch_ms(float(s))
    try:
        from datetime import datetime
        return int(datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() * 1000)
    except ValueError:
        return int(time.time() * 1000)


def normalise(raw: dict) -> dict | None:
    """Return a canonical telemetry dict, or None if the message has no vehicle id."""
    if not isinstance(raw, dict):
        return None
    vid = _pick(raw, ALIASES["vehicle_id"])
    if vid is None:
        return None
    ign = _pick(raw, ALIASES["ignition"])
    if isinstance(ign, str):
        ign = ign.strip().lower() in ("1", "true", "on", "yes")
    dtc = _pick(raw, ALIASES["dtc"]) or []
    if isinstance(dtc, str):
        dtc = [c.strip() for c in dtc.replace(";", ",").split(",") if c.strip()]
    return {
        "vehicle_id": str(vid),
        "driver_id": str(_pick(raw, ALIASES["driver_id"]) or f"drv-{vid}"),
        "ts": to_epoch_ms(_pick(raw, ALIASES["ts"])),
        "lat": _num(_pick(raw, ALIASES["lat"])),
        "lon": _num(_pick(raw, ALIASES["lon"])),
        "speed_kmph": max(0.0, _num(_pick(raw, ALIASES["speed_kmph"]), 0.0)),
        "soc_pct": _num(_pick(raw, ALIASES["soc_pct"])),
        "battery_temp_c": _num(_pick(raw, ALIASES["battery_temp_c"])),
        "ignition": True if ign is None else bool(ign),
        "dtc": list(dtc),
    }


# ---------------------------------------------------------------------------
# 2. Zones (simulated school zones in Kolkata; speed limits in km/h)
# ---------------------------------------------------------------------------
CITY_LIMIT = 50.0
ZONES = [  # name, lat, lon, radius_m, limit_kmph
    ("School zone - Salt Lake Sector II", 22.5868, 88.4090, 350, 25.0),
    ("School zone - New Town Action Area I", 22.5797, 88.4630, 350, 25.0),
    ("School zone - Park Circus", 22.5390, 88.3650, 300, 25.0),
    ("Hospital zone - EM Bypass", 22.5136, 88.4010, 300, 30.0),
]


def haversine_m(lat1, lon1, lat2, lon2) -> float:
    r = 6371000.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp, dl = p2 - p1, math.radians(lon2 - lon1)
    a = math.sin(dp / 2) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2) ** 2
    return 2 * r * math.asin(math.sqrt(a))


def zone_for(lat, lon):
    """Return (zone_name, limit) for a point; (None, CITY_LIMIT) outside all zones."""
    if lat is None or lon is None:
        return None, CITY_LIMIT
    for name, zl, zo, rad, lim in ZONES:
        if haversine_m(lat, lon, zl, zo) <= rad:
            return name, lim
    return None, CITY_LIMIT


# ---------------------------------------------------------------------------
# 3. Detectors (stateful per vehicle)
# ---------------------------------------------------------------------------
HARSH_BRAKE_MS2 = 3.5      # deceleration
HARSH_ACCEL_MS2 = 3.0
OVERSPEED_MARGIN = 5.0     # km/h over the limit before we alert
IDLE_SECONDS = 300
LOW_SOC = 15.0
HOT_BATTERY_C = 55.0
COOLDOWN_S = 60            # same rule for same vehicle at most once per minute
STALE_SECONDS = 60

SEVERITY = {
    "harsh_brake": "medium", "harsh_accel": "low", "overspeed": "medium", "school_zone_speeding": "high",
    "idling": "low", "low_battery": "medium", "battery_overheat": "high", "fault_code": "high",
    "signal_lost": "medium",
}


@dataclass
class VehicleState:
    last: dict | None = None
    idle_since: int | None = None
    last_fired: dict = field(default_factory=dict)


class Detector:
    def __init__(self):
        self.state: dict[str, VehicleState] = {}

    def _fire(self, st: VehicleState, t: dict, rule: str, value, limit, message: str, out: list):
        last = st.last_fired.get(rule)
        if last is not None and t["ts"] - last < COOLDOWN_S * 1000:
            return
        st.last_fired[rule] = t["ts"]
        zone, _ = zone_for(t["lat"], t["lon"])
        out.append({
            "type": "event", "rule": rule, "severity": SEVERITY[rule],
            "vehicle_id": t["vehicle_id"], "driver_id": t["driver_id"], "ts": t["ts"],
            "lat": t["lat"], "lon": t["lon"], "speed_kmph": t["speed_kmph"],
            "value": None if value is None else round(float(value), 2),
            "limit": limit, "zone": zone, "message": message,
        })

    def process(self, t: dict) -> list[dict]:
        """Feed one normalised telemetry record; return 0..n events."""
        out: list[dict] = []
        st = self.state.setdefault(t["vehicle_id"], VehicleState())
        prev = st.last
        # out-of-order or duplicate records are ignored for motion rules
        if prev is not None and t["ts"] > prev["ts"]:
            dt = (t["ts"] - prev["ts"]) / 1000.0
            if 0 < dt <= 10:
                acc = (t["speed_kmph"] - prev["speed_kmph"]) / 3.6 / dt
                if acc <= -HARSH_BRAKE_MS2:
                    self._fire(st, t, "harsh_brake", -acc, HARSH_BRAKE_MS2,
                               f"Harsh braking: {prev['speed_kmph']:.0f} -> {t['speed_kmph']:.0f} km/h in {dt:.0f}s", out)
                elif acc >= HARSH_ACCEL_MS2:
                    self._fire(st, t, "harsh_accel", acc, HARSH_ACCEL_MS2,
                               f"Harsh acceleration: {prev['speed_kmph']:.0f} -> {t['speed_kmph']:.0f} km/h in {dt:.0f}s", out)
        if prev is None or t["ts"] >= prev["ts"]:
            zone, limit = zone_for(t["lat"], t["lon"])
            if t["speed_kmph"] > limit + OVERSPEED_MARGIN:
                rule = "school_zone_speeding" if zone else "overspeed"
                where = zone or "city road"
                self._fire(st, t, rule, t["speed_kmph"], limit,
                           f"{t['speed_kmph']:.0f} km/h in {where} (limit {limit:.0f})", out)
            # idling: ignition on, not moving
            if t["ignition"] and t["speed_kmph"] < 1.0:
                if st.idle_since is None:
                    st.idle_since = t["ts"]
                elif t["ts"] - st.idle_since >= IDLE_SECONDS * 1000:
                    mins = (t["ts"] - st.idle_since) / 60000
                    self._fire(st, t, "idling", mins, IDLE_SECONDS / 60, f"Idling with motor on for {mins:.0f} min", out)
            else:
                st.idle_since = None
            if t["soc_pct"] is not None and t["soc_pct"] < LOW_SOC:
                self._fire(st, t, "low_battery", t["soc_pct"], LOW_SOC,
                           f"Battery at {t['soc_pct']:.0f}% - send to nearest charger", out)
            if t["battery_temp_c"] is not None and t["battery_temp_c"] > HOT_BATTERY_C:
                self._fire(st, t, "battery_overheat", t["battery_temp_c"], HOT_BATTERY_C,
                           f"Battery temperature {t['battery_temp_c']:.0f} C - stop and cool down", out)
            if t["dtc"]:
                self._fire(st, t, "fault_code", None, None, "Fault code(s): " + ", ".join(map(str, t["dtc"])), out)
            st.last = t
        return out

    def stale(self, now_ms: int) -> list[dict]:
        """Vehicles that went silent (call every few seconds)."""
        out: list[dict] = []
        for vid, st in self.state.items():
            if st.last and now_ms - st.last["ts"] > STALE_SECONDS * 1000:
                t = dict(st.last, ts=now_ms)
                self._fire(st, t, "signal_lost", (now_ms - st.last["ts"]) / 1000, STALE_SECONDS,
                           f"No data for {(now_ms - st.last['ts']) / 1000:.0f}s", out)
        return out


# ---------------------------------------------------------------------------
# 4. Driver safety score (0-100, rolling)
# ---------------------------------------------------------------------------
PENALTY = {"harsh_brake": 4, "harsh_accel": 2, "overspeed": 5, "school_zone_speeding": 12, "idling": 1}
RECOVERY_PER_MIN = 3.0  # clean driving earns points back (an hour of clean driving undoes a bad day)


def current_score(s: dict, now_ms: int) -> dict:
    """Score record as it stands now: adds the recovery earned since the driver's last event."""
    mins = max(0.0, (now_ms - s.get("ts", now_ms)) / 60000)
    score = round(min(100.0, s["score"] + mins * RECOVERY_PER_MIN), 1)
    return dict(s, score=score, band=band(score))


class Scorer:
    def __init__(self):
        self.scores: dict[str, dict] = {}

    def _get(self, driver_id: str, vehicle_id: str, ts: int) -> dict:
        s = self.scores.get(driver_id)
        if s is None:
            s = {"driver_id": driver_id, "vehicle_id": vehicle_id, "score": 100.0, "events": 0,
                 "by_rule": {}, "updated": ts}
            self.scores[driver_id] = s
        return s

    def recover(self, s: dict, ts: int):
        mins = max(0.0, (ts - s["updated"]) / 60000)
        s["score"] = min(100.0, s["score"] + mins * RECOVERY_PER_MIN)
        s["updated"] = max(s["updated"], ts)

    def apply(self, ev: dict) -> dict | None:
        """Apply one event; return the updated score record (only for driving events)."""
        pen = PENALTY.get(ev.get("rule"))
        if pen is None:
            return None
        s = self._get(ev["driver_id"], ev["vehicle_id"], ev["ts"])
        self.recover(s, ev["ts"])
        s["score"] = max(0.0, s["score"] - pen)
        s["events"] += 1
        s["by_rule"][ev["rule"]] = s["by_rule"].get(ev["rule"], 0) + 1
        s["vehicle_id"] = ev["vehicle_id"]
        out = dict(s, type="score", score=round(s["score"], 1), band=band(s["score"]), ts=ev["ts"])
        out["by_rule"] = dict(s["by_rule"])
        return out


def band(score: float) -> str:
    return "safe" if score >= 85 else ("watch" if score >= 65 else "coach now")


# ---------------------------------------------------------------------------
# 5. Demo fleet simulator (clearly SIMULATED data)
# ---------------------------------------------------------------------------
# Loops through real Kolkata areas. Each van follows its waypoints; scripted scenarios make every
# rule fire within the first few minutes so a judge sees the whole pipeline quickly.
ROUTES = [
    [(22.5868, 88.4090), (22.5805, 88.4180), (22.5726, 88.4335), (22.5797, 88.4630), (22.5868, 88.4090)],
    [(22.5390, 88.3650), (22.5448, 88.3800), (22.5530, 88.3960), (22.5390, 88.3650)],
    [(22.5136, 88.4010), (22.5250, 88.3960), (22.5390, 88.3650), (22.5136, 88.4010)],
    [(22.5726, 88.3639), (22.5650, 88.3500), (22.5530, 88.3510), (22.5726, 88.3639)],
]
DRIVERS = ["Arif", "Bapi", "Chandan", "Debu", "Esha", "Farhan", "Gopal", "Hena", "Imran", "Jaya"]


@dataclass
class Van:
    vid: str
    driver: str
    route: list
    seg: int = 0
    frac: float = 0.0
    speed: float = 0.0
    soc: float = 80.0
    batt_t: float = 34.0
    style: str = "normal"   # normal | aggressive | careful
    script: list = field(default_factory=list)  # list of (t_offset_s, action)
    idle_left: int = 0


class FleetSim:
    def __init__(self, n=10, seed=7, start_ms=None, cycle_s=600):
        self.rng = random.Random(seed)
        self.cycle_s = cycle_s  # scenarios repeat every cycle_s seconds so a live demo always has fresh alerts
        self.t0 = start_ms or int(time.time() * 1000)
        self.tick = 0
        self.vans: list[Van] = []
        for i in range(n):
            style = "aggressive" if i in (1, 6) else ("careful" if i in (3, 8) else "normal")
            v = Van(vid=f"KOL-EV-{101 + i}", driver=f"drv-{DRIVERS[i % len(DRIVERS)].lower()}",
                    route=ROUTES[i % len(ROUTES)], frac=self.rng.random(), soc=self.rng.uniform(35, 95),
                    style=style)
            self.vans.append(v)
        # scripted scenarios (seconds after start) so every rule shows up early
        self.vans[1].script = [(20, "brake"), (60, "speed"), (140, "brake")]
        self.vans[6].script = [(40, "speed"), (90, "brake")]
        self.vans[2].script = [(30, "hot")]
        self.vans[4].soc = 14.0   # starts nearly empty -> low_battery alert, recharged later in the cycle
        self.vans[4].script = [(5, "lowbatt"), (200, "charged")]
        self.vans[5].script = [(50, "dtc")]
        self.vans[7].script = [(10, "idle")]

    def _pos(self, v: Van):
        a, b = v.route[v.seg], v.route[(v.seg + 1) % len(v.route)]
        return a[0] + (b[0] - a[0]) * v.frac, a[1] + (b[1] - a[1]) * v.frac

    def step(self, dt_s=1.0) -> list[dict]:
        """Advance every van by dt_s seconds; return one raw telemetry message per van."""
        self.tick += 1
        now_s = self.tick * dt_s
        phase = now_s % self.cycle_s if self.cycle_s else now_s
        out = []
        for v in self.vans:
            action = None
            for t_off, act in v.script:
                if abs(phase - t_off) < dt_s / 2 + 1e-9:
                    action = act
            target = {"aggressive": 46, "careful": 30, "normal": 36}[v.style] + self.rng.uniform(-4, 4)
            lat, lon = self._pos(v)
            zone, limit = zone_for(lat, lon)
            if zone and v.style != "aggressive":
                target = min(target, limit - 3)
            dtc = []
            if action == "brake":
                v.speed = max(0.0, v.speed - 18)          # ~5 m/s^2 for a second
            elif action == "speed":
                v.speed = limit + 18
            elif action == "idle":
                v.idle_left = 330
            elif action == "hot":
                v.batt_t = 61.0
            elif action == "lowbatt":
                v.soc = 14.0
            elif action == "charged":
                v.soc = 85.0  # back from the charger
            elif action == "dtc":
                dtc = ["P0A80"]  # hybrid/EV battery pack deterioration (example code)
            if v.idle_left > 0:
                v.idle_left -= int(dt_s)
                v.speed = max(0.0, v.speed - 2.5)   # pull over gently, then idle
            elif action not in ("brake", "speed"):
                v.speed += max(-2.5, min(2.5, target - v.speed))
            v.speed = max(0.0, v.speed)
            # move along the segment
            a, b = v.route[v.seg], v.route[(v.seg + 1) % len(v.route)]
            seg_m = max(1.0, haversine_m(a[0], a[1], b[0], b[1]))
            v.frac += (v.speed / 3.6 * dt_s) / seg_m
            while v.frac >= 1.0:
                v.frac -= 1.0
                v.seg = (v.seg + 1) % len(v.route)
            v.soc = max(3.0, v.soc - v.speed * dt_s / 3600 * 0.12)
            if v.soc < 20 and v is not self.vans[4]:
                v.soc = 90.0  # other vans visit a charger before running low (only van 105 shows low battery)
            v.batt_t += (-0.05 if v.batt_t > 34 else 0.01) + v.speed / 4000
            lat, lon = self._pos(v)
            out.append({
                "vehicleId": v.vid, "driverId": v.driver, "timestamp": self.t0 + int(now_s * 1000),
                "latitude": round(lat, 6), "longitude": round(lon, 6), "speed": round(v.speed, 1),
                "soc": round(v.soc, 1), "batteryTemp": round(v.batt_t, 1), "ignition": True,
                "faultCodes": dtc, "simulated": True,
            })
        return out
