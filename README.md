# AirWatch

A small, self-contained web app for **continuous sensor ingestion**, **time-window rolling averages**, and **threshold alerts** with live Server-Sent Events (SSE) updates and SQLite storage.

It ships with a clean, accessible, zero-dependency frontend (plain HTML, CSS, and JavaScript) and a built-in environmental simulator so you can see live streams immediately or feed readings from your own sensors over HTTP.

## Features

- **Continuous HTTP ingestion** — `POST /api/readings` and `POST /api/readings/batch` with Pydantic validation and automatic station registration.
- **Time-window rolling averages** — `30s`, `1m`, `5m`, `15m`, and `1h` trailing windows computed directly from timestamped readings (`avg`, `min`, `max`, sample count, and rising/falling/steady trend).
- **Threshold alerts with hysteresis** — warning and critical high/low bounds evaluated against either the rolling average or raw readings, with automatic escalation, deduplication, resolution, and acknowledgement.
- **Live streaming UI** — real-time updates over SSE (`GET /api/stream`) with pause/resume control, automatic reconnection, interactive SVG trend chart (hover or keyboard arrows), editable thresholds, manual test spike injector, and CSV export.
- **Accessible by default** — semantic landmarks, skip link, keyboard-operable controls, visible focus states, tabular numerals, `aria-live` alert announcements, and status badges using text and shape alongside color.

## Project structure

```
airwatch/
├── app/
│   ├── main.py          # FastAPI routes, SSE stream, static serving
│   ├── config.py        # Settings, metrics, default stations
│   ├── db.py            # SQLite schema (WAL mode) and indexed queries
│   ├── models.py        # Pydantic schemas and input validation
│   ├── rolling.py       # Pure time-window rolling average helpers
│   ├── alerts.py        # Threshold evaluation and hysteresis rules
│   ├── service.py       # Shared ingestion flow, alert lifecycle, broadcaster
│   ├── simulator.py     # Optional background sensor simulator
│   └── static/          # Plain HTML, CSS, and JS frontend
├── scripts/
│   └── send_reading.py  # CLI helper to post a single reading
└── tests/               # Unit and integration tests (pytest)
```

## Quick start

```bash
python3 -m venv .venv
source .venv/bin/activate
pip install -r requirements-dev.txt
uvicorn app.main:app --reload
```

Open `http://localhost:8000`.

### Environment variables

| Variable | Default | Description |
|---|---|---|
| `DB_PATH` | `./airwatch.db` | Path to the SQLite database file |
| `ENABLE_SIMULATOR` | `true` | Set to `false` when ingesting only real sensor data |
| `SIMULATOR_INTERVAL_SECONDS` | `2.0` | Seconds between simulated ticks (`0.5`–`60`) |
| `DEFAULT_WINDOW_SECONDS` | `60` | Default rolling window (`30`, `60`, `300`, `900`, `3600`) |
| `SEED_HISTORY_SECONDS` | `180` | Initial demo backfill when DB is empty (`0` to skip) |

## Sending readings

Single reading via `curl`:

```bash
curl -X POST http://localhost:8000/api/readings \
  -H "Content-Type: application/json" \
  -d '{"station_id": "lab-north", "metric": "co2", "value": 1080}'
```

Or with the included helper script:

```bash
python3 scripts/send_reading.py --station lab-north --metric co2 --value 1080
```

Supported metrics: `temperature` (°C), `humidity` (%), `pm25` (µg/m³), `co2` (ppm).

## Key API endpoints

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/api/readings` | Ingest a single sensor reading |
| `POST` | `/api/readings/batch` | Ingest up to 200 readings at once |
| `GET` | `/api/summary` | Rolling stats and status per metric for a station |
| `GET` | `/api/series` | Time-series points with trailing rolling average |
| `GET` | `/api/readings` | Recent raw readings (filterable) |
| `GET` | `/api/readings/export` | Download readings as CSV |
| `GET` / `PUT` | `/api/thresholds` / `/api/thresholds/{metric}` | View or update alert rules |
| `GET` | `/api/alerts` | List active and resolved alerts |
| `POST` | `/api/alerts/{id}/acknowledge` | Acknowledge an active alert |
| `GET` | `/api/stream` | Server-Sent Events live stream |
| `GET` / `POST` | `/api/simulator` | Check or pause/resume the demo simulator |

## Running tests

```bash
pytest -v
```
