# FleetPulse — live driver-safety & EV-health alerts on Condense

**Configure 2026: A Mobility Hackathon** · Team **shaon5775** (Team ID CFG-UDRE, solo)

FleetPulse helps the dispatcher of a small **electric-van delivery fleet in Kolkata** see trouble *while the van is
still on the road* — not at the end of the shift. Telemetry from every van flows through a Condense pipeline that
detects risky driving and battery problems in real time, keeps a fair 0–100 safety score per driver, and shows it all
on a live map.

> **All vehicle data in this project is SIMULATED** (our `FleetSim` generator). No real vehicles, drivers or personal
> data are used. School/hospital zones are approximate demo zones.

**Demo video (2.5 min):** https://youtu.be/-KuxzhsMT74

**Live dashboard (running on Condense):** https://app.condense.io/e33d679d-9368-45ca-9e72-c88a0c51ae17/
The simulated scenarios (harsh braking, school-zone speeding, hot battery, fault code, idling, low battery) repeat
every 10 minutes, so fresh alerts always appear.

### For the jury — how to see it on Condense
* **Workspace:** `shaon5775` (Configure 2026) → **Sandbox** environment → **Pipelines**. Three stages, all *Running* on
  version **v1.0.4** of our custom app: `fleetpulse-producer`, `fleetpulse-detector`, `fleetpulse-scorer`.
  (`shaon5775_envcheck_sim` is only an early connection check, not part of FleetPulse.)
* **App code inside Condense:** Applications → Published → `fleetpulse` (Transform). Same code as this repo.
* **Kafka topics** (hackathon cluster, Kafka portal): `shaon5775_telemetry` → `shaon5775_events` → `shaon5775_scores`.
* **Live dashboard (no login):** link above. Raw JSON: add `api/state` to the link.
* **What to look for:** the alert feed fills within a minute (harsh brake, school-zone speeding, hot battery, fault
  code, idling); van `KOL-EV-105` shows low battery; driver scores drop on each alert and recover with clean driving.
* **No passwords are shared anywhere.** Kafka credentials exist only in masked Condense ENV fields.
* **Architecture diagram + Condense pipeline screenshots:** [`shaon5775.zip`](shaon5775.zip).

![architecture](architecture.svg)

## The problem
Small EV delivery fleets (groceries, parcels, medicines) lose money and safety in three ways that today are only
noticed after the trip, from complaints or a dead battery:

* **Risky driving** – harsh braking/acceleration and speeding, worst of all near schools and hospitals.
* **Battery trouble** – low state of charge far from a charger, an overheating pack, fault codes.
* **Waste** – vans idling with the motor on.

## What FleetPulse does
| Stage (Condense) | Input → output | What it does |
|---|---|---|
| `producer` | — → `shaon5775_telemetry` | Simulates 10 vans on real Kolkata routes (1 msg/van/s): GPS, speed, SoC, battery temp, ignition, fault codes. Scripted scenarios make every rule fire in the first minutes. |
| `detector` | `shaon5775_telemetry` → `shaon5775_events` | Stateful per-vehicle rules: harsh brake (≥3.5 m/s²), harsh acceleration (≥3.0 m/s²), overspeed (limit+5 km/h), **school/hospital-zone speeding** (25/30 km/h geofences), idling > 5 min, SoC < 15 %, battery > 55 °C, fault codes, signal lost > 60 s. One alert per rule per van per minute (no alert storms); out-of-order records are ignored. |
| `scorer` | `shaon5775_events` (+ telemetry) → `shaon5775_scores` | Rolling 0–100 driver safety score (penalties per event, slow recovery for clean driving), bands *safe / watch / coach now*, and the **live dispatcher dashboard** (map, alert feed, scores) served over HTTPS from the same Condense deployment. |

Telemetry field names are normalised through an alias table, so the detector also accepts other sources (e.g. the
Condense Telematics simulator or real trackers: `deviceId`, `lat/lng`, `speed`, `fuelLevel`, …).

## How it uses Condense
* One **custom application** (`fleetpulse`, Python) built and published as a **Transform** in the Condense IDE;
  the same image is deployed three times with a different `ROLE` environment variable.
* All topics and consumer groups live on the **Condense-managed Kafka** under the team prefix `shaon5775_`
  (created in the Kafka portal).
* The scorer uses Condense's **Expose HTTPS Server** so the dashboard is reachable without any other hosting.

## Run it
### On Condense
1. Topics: `shaon5775_telemetry`, `shaon5775_events`, `shaon5775_scores` (2 partitions each).
2. Applications → `fleetpulse` → Publish (Transform). The Dockerfile installs the bundled Kafka client wheel
   (the build network cannot reach PyPI) and **runs the unit tests during the build**.
3. Deploy three times with these ENVs:

| ENV | producer | detector | scorer |
|---|---|---|---|
| `ROLE` | `producer` | `detector` | `scorer` |
| `KAFKA_BOOTSTRAP` | broker host:port | same | same |
| `KAFKA_USERNAME` / `KAFKA_PASSWORD` | team Kafka login (never commit it) | same | same |
| `TOPIC_PREFIX` | `shaon5775_` | same | same |
| HTTPS port | 8080 | 8080 | 8080 (dashboard) |

Optional: `KAFKA_SECURITY_PROTOCOL` / `KAFKA_SASL_MECHANISM` (default `auto`: tries SASL_PLAINTEXT/SASL_SSL with
SCRAM-SHA-512/256/PLAIN), `SIM_VEHICLES` (10), `SIM_INTERVAL_MS` (1000), `GROUP_ID`.

### Locally (no Kafka needed)
```bash
pip install -r requirements.txt
python test_fleetpulse.py            # 11 unit tests (incl. a 6-hour fleet run)
ROLE=offline PORT=8080 python main.py  # whole pipeline in memory -> http://localhost:8080
```

## Files
| File | What |
|---|---|
| `fleetpulse.py` | pure logic: normaliser, zones, `Detector`, `Scorer`, `FleetSim` |
| `main.py` | Kafka I/O (confluent-kafka), roles, retries/reconnects, dashboard HTTP server |
| `dashboard.html` | dispatcher UI (Leaflet + OpenStreetMap) |
| `test_fleetpulse.py` | unit tests (run in the Docker build) |
| `Dockerfile`, `requirements.txt`, `confluent_kafka-2.6.1-…whl` | container build (wheel = official PyPI file, sha256 `15af5ae70c9376aba62462f20dbc846364a41f6ae4071baac36a3adb44ec29bb`) |
| `architecture.svg` | diagram above |

## Disclosures
* **Built during the 48-hour window** (28–29 Nov 2026). Before the window only a written plan existed.
* **AI tools:** Claude (Anthropic) wrote most of the code, tests, README and diagram from our plan; every rule was
  checked with unit tests and by running the pipeline. The Kafka password is never stored in code or files; it is
  typed by the team member into masked Condense ENV fields. No personal data is used.
* **Third-party:** confluent-kafka (Apache-2.0), Leaflet (BSD-2), OpenStreetMap tiles (ODbL). No other reused code.
* **Simulated data:** all vehicles, drivers (first names only, fictional) and events are generated.

License: MIT.
