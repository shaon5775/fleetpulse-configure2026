"""Unit tests for the FleetPulse rules: python -m pytest -q  (or: python test_fleetpulse.py)."""
from fleetpulse import Detector, FleetSim, Scorer, normalise, zone_for


T0 = 1_764_000_000_000  # epoch ms base, offsets below are in ms


def rec(ts, speed, lat=22.60, lon=88.30, **kw):
    base = {"vehicleId": "V1", "driverId": "D1", "timestamp": T0 + ts, "latitude": lat, "longitude": lon,
            "speed": speed, "soc": 70, "batteryTemp": 35, "ignition": True}
    base.update(kw)
    return normalise(base)


def rules(evs):
    return [e["rule"] for e in evs]


def test_normalise_aliases_and_units():
    t = normalise({"deviceId": 7, "time": 1_700_000_000, "lat": "22.5", "lng": 88.3, "speed": "40",
                   "ignition": "on", "dtcCodes": "P0A80;U0100"})
    assert t["vehicle_id"] == "7" and t["ts"] == 1_700_000_000_000
    assert t["speed_kmph"] == 40 and t["ignition"] is True and t["dtc"] == ["P0A80", "U0100"]
    assert normalise({"speed": 10}) is None


def test_harsh_brake_and_accel():
    d = Detector()
    assert d.process(rec(0, 40)) == []
    assert rules(d.process(rec(1000, 20))) == ["harsh_brake"]      # 5.6 m/s^2
    assert rules(d.process(rec(2000, 32))) == ["harsh_accel"]      # 3.3 m/s^2
    assert d.process(rec(3000, 34)) == []


def test_cooldown_blocks_repeats():
    d = Detector()
    d.process(rec(0, 40)); d.process(rec(1000, 20))
    d.process(rec(2000, 40))
    assert "harsh_brake" not in rules(d.process(rec(3000, 20)))   # within 60 s


def test_school_zone_vs_city_speeding():
    name, lim = zone_for(22.5868, 88.4090)
    assert name and lim == 25
    d = Detector()
    assert rules(d.process(rec(0, 35, lat=22.5868, lon=88.4090))) == ["school_zone_speeding"]
    d2 = Detector()
    assert d2.process(rec(0, 52)) == []                      # 50 + 5 margin
    assert rules(d2.process(rec(1000, 58))) == ["overspeed"]


def test_health_rules():
    d = Detector()
    evs = d.process(rec(0, 30, soc=10, batteryTemp=60, faultCodes=["P0A80"]))
    assert set(rules(evs)) == {"low_battery", "battery_overheat", "fault_code"}


def test_idling_and_signal_lost():
    d = Detector()
    for s in range(0, 301, 10):
        evs = d.process(rec(s * 1000, 0))
    assert rules(evs) == ["idling"]
    assert rules(d.stale(T0 + 301_000 + 61_000)) == ["signal_lost"]


def test_out_of_order_ignored():
    d = Detector()
    d.process(rec(5000, 40))
    assert d.process(rec(4000, 10)) == []


def test_scorer_penalty_and_recovery():
    s = Scorer()
    ev = {"rule": "school_zone_speeding", "driver_id": "D1", "vehicle_id": "V1", "ts": 0}
    out = s.apply(ev)
    assert out["score"] == 88 and out["band"] == "safe"
    out = s.apply(dict(ev, rule="harsh_brake", ts=60_000 * 2))  # 2 min later: +6 back, -4
    assert out["score"] == 90
    assert s.apply(dict(ev, rule="low_battery")) is None


def test_simulator_fires_every_rule_quickly():
    sim, d, seen = FleetSim(), Detector(), set()
    for _ in range(400):
        for raw in sim.step(1.0):
            for e in d.process(normalise(raw)):
                seen.add(e["rule"])
    assert {"harsh_brake", "school_zone_speeding", "battery_overheat", "low_battery",
            "fault_code", "idling"} <= seen


def test_simulator_scenarios_repeat():
    sim, d, late = FleetSim(cycle_s=600), Detector(), set()
    for i in range(1300):
        for raw in sim.step(1.0):
            for e in d.process(normalise(raw)):
                if i >= 600:
                    late.add(e["rule"])
    assert {"harsh_brake", "low_battery", "battery_overheat", "fault_code"} <= late, late


def test_long_run_stays_readable():
    """6 simulated hours: low battery only for the scripted van, and scores do not sink to zero."""
    from fleetpulse import Scorer, current_score
    sim, d, sc = FleetSim(), Detector(), Scorer()
    low = set(); last = {}
    for _ in range(6 * 3600):
        for raw in sim.step(1.0):
            for e in d.process(normalise(raw)):
                if e["rule"] == "low_battery":
                    low.add(e["vehicle_id"])
                r = sc.apply(e)
                if r:
                    last[r["driver_id"]] = r
    now = sim.t0 + sim.tick * 1000
    scores = sorted(current_score(r, now)["score"] for r in last.values())
    assert low == {"KOL-EV-105"}, low
    assert scores[len(scores) // 2] >= 60, scores


if __name__ == "__main__":
    import sys
    fns = [v for k, v in dict(globals()).items() if k.startswith("test_")]
    for f in fns:
        f()
    print(f"{len(fns)} tests passed")
    sys.exit(0)
