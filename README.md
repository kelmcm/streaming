# City Heartbeats

A streaming data pipeline to display real-time bus location and capacity data as the "heartbeat" of a city.

![City Heartbeats demo](docs/images/city-heartbeats.gif)

*Each glowing orb is a live bus scaled and colored by passenger occupancy, pooling into density clouds that swell with a real-time heartbeat as fresh telemetry arrives.*

This repository holds all components of the data pipeline:
- **Python Package (`src/transit/`)** — an installable package (`transit`) with three components:
  - **Realtime Poller** — Polls GTFS-Realtime Vehicle Position feeds and publishes JSON messages to Kafka (`transit.vehicle-positions`).
  - **Static Routes Loader** — A one-off bulk loader for static GTFS data into PostGIS that builds connected route geometry shapes (`shape_geoms`). Currently must be run manually whenever the static feed updates.
  - **Web API (FastAPI)**
    - `GET /api/static/routes` — Serves cached static route GeoJSON from PostGIS.
    - `GET /api/static/stops` — Serves cached static stop GeoJSON from PostGIS.
    - `GET /api/stream/vehicle-positions` — Streams enriched vehicle positions from Kafka (`transit.vehicle-positions-enriched`) over Server-Sent Events (SSE).
- **Apache Flink (`flink/`)** — A stateful Java Flink job (`VehiclePositionEnrichmentJob`) that consumes `transit.vehicle-positions`, joins against in-memory shapes, route metadata, and directions loaded periodically from PostGIS, predicts street-snapped trajectories, and publishes to the `transit.vehicle-positions-enriched` Kafka topic.
- **Web UI (`frontend/`)** — A MapLibre GL JS map layering live vehicle orbs, occupancy density clouds, and telemetry-driven heartbeats over OpenFreeMap.

![Pipeline architecture](docs/images/pipeline.png)

This codebase uses best practices from https://www.transit-data.com/.

---

## Local Development

### Prerequisites
- Docker & Docker Compose
- `uv` (only needed to run Python tests and linting locally)
- Copy `.env.example` to `.env` and fill in `STM_API_KEY` from the [STM Developers portal](https://www.stm.info/en/about/developers):
  ```sh
  cp .env.example .env
  ```
- Download the STM static GTFS zip from the same portal and unzip it into `data/GTFS_STM/` (the `data/` directory is gitignored).

### Run with Docker Compose
Start local Kafka, Kafka UI, PostGIS, Apache Flink (JobManager + TaskManager), the GTFS-Realtime poller, and the Web API (with hot reload via `compose.override.yaml`):
```sh
docker compose up --build
```

Load static GTFS data into PostGIS (one-time, or whenever the static feed updates), then restart `api` and `flink-taskmanager` so they pick up the freshly loaded shapes immediately:
```sh
docker compose run --rm ingest --path data/GTFS_STM --agency-id STM
docker compose restart api flink-taskmanager
```

Open in browser:
- **Map UI & API:** `http://localhost:8000` (health check: `/health`, SSE stream: `/api/stream/vehicle-positions`)
- **Kafka UI:** `http://localhost:8080`
- **Flink Web UI:** `http://localhost:8081`

Stop all containers:
```sh
docker compose down
```

### Tests
Run Python tests & linter:
```sh
uv run pytest
uv run ruff check
```

Run Java Flink unit tests:
```sh
docker build ./flink
```

## Deployment

Pushes to `main` build and publish images to GitHub Container Registry:
- `.github/workflows/docker.yml` → `ghcr.io/kelmcm/streaming:sha-<shortsha>` and `:main`
- `.github/workflows/docker-flink.yml` (runs when `flink/**` changes) → `ghcr.io/kelmcm/streaming-flink:sha-<shortsha>` and `:main`

These images can be hosted anywhere with access to Kafka and PostGIS.

---

## Data Attribution & Terms of Use

Transit data is provided by the [Société de transport de Montréal (STM)](https://www.stm.info/en/about/developers) under the [Creative Commons Attribution 4.0 (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/) licence. This is an unofficial project and is not affiliated with or endorsed by the STM.
