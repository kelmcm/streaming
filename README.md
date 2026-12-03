# Streaming Transit Data

A streaming data pipeline for transit data (Kafka, PostGIS, FastAPI/SSE, MapLibre).

This repository holds an installable Python package (`transit`) with three runtime components:
- **Realtime Poller (`transit-poller`)** — Polls GTFS-Realtime feeds (e.g. STM vehicle positions) with timestamp deduplication and exponential backoff, and publishes JSON records to Kafka (`transit.vehicle-positions`).
- **Static Loader (`transit-ingest-static`)** — Bulk-loads static GTFS feeds into PostGIS and builds connected route geometry shapes (`shape_geoms`).
- **Web API & UI (`transit.api.main:app`)** — Serves static route/stop GeoJSON from PostGIS, enriches real-time vehicle positions from Kafka with predicted street-snapped trajectories over Server-Sent Events (SSE), and hosts the MapLibre web UI.

The static data model looks like:

![gtfs-erd.png](docs/images/gtfs-erd.png)

This codebase uses best practices from https://www.transit-data.com/.

## Backlog
- Flink job to enrich streaming data with static postgres data
- Automatic batch loading of static GTFS data to postgres
- Updated front end
- Add more transit agencies

---

## 1. Local Development & Testing

### Prerequisites
- Docker & Docker Compose (or Python 3.13 + `uv` for local runs)
- Copy `.env.example` to `.env` and fill in `STM_API_KEY`:
  ```sh
  cp .env.example .env
  ```

### Run with Docker Compose
Start local Kafka, Kafka UI, PostGIS, the GTFS-Realtime poller, and the Web API (with hot reload via `compose.override.yaml`):
```sh
docker compose up --build
```

Load static GTFS data into PostGIS (one-time, or whenever the static feed updates):
```sh
docker compose run --rm ingest --path data/GTFS_STM --agency-id STM
```

Open in browser:
- **Map UI & API:** `http://localhost:8000` (health check: `/health`, SSE stream: `/api/stream/vehicle_positions`)
- **Kafka UI:** `http://localhost:8080`

Stop all containers:
```sh
docker compose down
```

### Run Locally with `uv`
If Kafka and Postgres are already running locally:
```sh
uv sync
uv run transit-ingest-static --path data/GTFS_STM --agency-id STM
uv run transit-poller --agency STM
uv run uvicorn transit.api.main:app --reload --port 8000
```

### Tests & Linting
Run unit tests and linting before pushing:
```sh
uv run pytest
uv run ruff check
```

---

## 2. Container & Kubernetes Deployment

A single `linux/amd64` container image (running as non-root UID `1000`, exposing port `8080`) runs both workloads:
- **Poller (`transit-poller --agency STM`):** requires `KAFKA_BOOTSTRAP_SERVERS` and `STM_API_KEY` (from a Secret). Pre-create the Kafka topic `transit.vehicle-positions` if your broker disables topic auto-creation.
- **API & UI (`uvicorn transit.api.main:app --host 0.0.0.0 --port 8080`):** requires `KAFKA_BOOTSTRAP_SERVERS` and PostGIS credentials (`POSTGRES_HOST`/`PGHOST`, `POSTGRES_PORT`/`PGPORT`, `POSTGRES_DB`/`PGDATABASE`, `POSTGRES_USER`/`PGUSER`, `POSTGRES_PASSWORD`/`PGPASSWORD`). Exposes `GET /health` for readiness/liveness probes.

### Step 1: Build & Publish a New Image
Push tested changes to `main` (or a `v*` tag):
```sh
git push origin main
```
GitHub Actions (`.github/workflows/docker.yml`) automatically builds a `linux/amd64` image and publishes it to GitHub Container Registry (`https://github.com/kelmcm/streaming/pkgs/container/streaming`) under:
- `ghcr.io/kelmcm/streaming:sha-<shortsha>` *(recommended immutable tag for Kubernetes manifests)*
- `ghcr.io/kelmcm/streaming:main`

### Step 2: Deploy the New Tag
Update the image tag to `ghcr.io/kelmcm/streaming:sha-<shortsha>` in your Kubernetes / GitOps manifest for both the `poller` and `api` containers and roll out the change.

### Step 3: Load Static GTFS into an In-Cluster PostGIS Database
If Postgres is only reachable from inside the cluster, run a temporary TCP proxy pod in your app namespace and stream the static GTFS feed from your laptop:

In **Terminal 1** (keep running during the load):
```sh
kubectl -n <namespace> run pg-proxy --restart=Never --image=alpine/socat -- TCP-LISTEN:5432,fork,reuseaddr TCP:<postgres-service-host>:5432
kubectl -n <namespace> wait --for=condition=Ready pod/pg-proxy
kubectl -n <namespace> port-forward pod/pg-proxy 15432:5432
```

In **Terminal 2**:
```sh
uv run transit-ingest-static --path data/GTFS_STM --agency-id STM --db-url "postgresql://<user>:<password>@127.0.0.1:15432/<db>"

# Clean up the temporary proxy pod and restart the API to refresh cached route GeoJSON
kubectl -n <namespace> delete pod pg-proxy
kubectl -n <namespace> rollout restart deploy/api
```

---

## Data Attribution & Terms of Use

Transit data is provided by the [Société de transport de Montréal (STM)](https://www.stm.info/en/about/developers) under the [Creative Commons Attribution 4.0 (CC BY 4.0)](https://creativecommons.org/licenses/by/4.0/) licence. This is an unofficial project and is not affiliated with or endorsed by the STM.

- [ ] **TODO:** Add the STM attribution and unofficial-site disclaimer footer to the website (`frontend/index.html`) before publishing publicly.
