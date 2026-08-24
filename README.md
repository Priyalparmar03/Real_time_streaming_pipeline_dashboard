# Real-Time Streaming Pipeline with Live ML Scoring

![CI](https://github.com/<your-username>/realtime-ml-pipeline/actions/workflows/ci.yml/badge.svg)
![CD](https://github.com/<your-username>/realtime-ml-pipeline/actions/workflows/cd.yml/badge.svg)

A real-time data engineering + machine learning pipeline: live crypto trade ticks are ingested from Binance, streamed through Kafka, aggregated in sliding windows, scored for anomalies with an ML model, stored in ClickHouse, and visualized on a live Flask dashboard.

Built as a portfolio project for the **DEAI Erasmus Mundus** application, specifically to demonstrate DE and AI working together as one engineered system — not a notebook demo, and not a hand-wavy anomaly count.

![Architecture](docs/architecture.png)

---

## What's actually implemented

| Component | Status | Where |
|---|---|---|
| Binance WebSocket ingestion | ✅ implemented | `producer/binance_ws_client.py` |
| Kafka producer | ✅ implemented | `producer/kafka_producer.py` |
| Stream consumer + windowed aggregation | ✅ implemented | `consumer/stream_processor.py` |
| ClickHouse batched writer + schema | ✅ implemented — `scored_ticks`, `raw_ticks`, `pipeline_events` | `consumer/clickhouse_writer.py`, `storage/clickhouse_schema.sql` |
| ML scoring (Isolation Forest) | ✅ implemented | `ml/scorer.py`, `ml/train_isolation_forest.py` |
| Rigorous ML evaluation vs. baseline | ✅ implemented | `ml/evaluate.py` → `docs/evaluation_results.md` |
| Flask dashboard (KPIs, chart, logs) | ✅ implemented, dual-backend | `dashboard/app.py` |
| Unit tests | ✅ 9 tests passing | `tests/` |
| CI (GitHub Actions) | ✅ lint → test+coverage → docker build validation | `.github/workflows/ci.yml` |
| CD (GitHub Actions) | ✅ builds + pushes images to GHCR on merge to `main`, gated on CI passing | `.github/workflows/cd.yml` |
| Dockerized services | ✅ producer, consumer, dashboard each containerized | `producer/Dockerfile`, `consumer/Dockerfile`, `dashboard/Dockerfile` |
| Dockerized Kafka + ClickHouse | ✅ implemented | `docker-compose.yml` |

The dashboard supports **two interchangeable data backends** behind the same interface — `SimulatedFeed` (zero infra, runs immediately) and `ClickHouseFeed` (real pipeline data). Toggle with `USE_CLICKHOUSE=true` once the full pipeline is running. Routes and frontend code are identical either way.

---

## Architecture

```
Binance WebSocket ─▶ Producer ─▶ Kafka/Redpanda (price-ticks)
                                        │
                                        ▼
                              Stream Consumer
                        (sliding-window aggregation)
                                        │
                              ┌─────────┴─────────┐
                              ▼                   ▼
                        ML Scorer            ClickHouse
                    (Isolation Forest)      (batched writes)
                                                    │
                                                    ▼
                                          Flask Dashboard
                                    (KPIs · live chart · log console)
```

## Tech Stack

| Layer | Choice |
|---|---|
| Data source | Binance public WebSocket API — no auth required |
| Ingestion | Apache Kafka (Redpanda-compatible broker via Docker) |
| Stream processing | Python consumer, sliding-window aggregation |
| Storage | ClickHouse (`MergeTree`, materialized 1-min rollup view) |
| ML | Isolation Forest, evaluated against a z-score baseline |
| Dashboard | Flask + Chart.js — real API endpoints, not a notebook widget |
| Testing/CI | pytest, GitHub Actions |

## Project Structure

```
realtime-ml-pipeline/
├── README.md
├── docker-compose.yml
├── requirements.txt
├── .env.example
├── .github/workflows/
│   ├── ci.yml                 # lint → test+coverage → docker build validation
│   └── cd.yml                 # build + push images to GHCR on merge to main
├── producer/
│   ├── binance_ws_client.py
│   ├── kafka_producer.py
│   └── Dockerfile
├── consumer/
│   ├── stream_processor.py
│   ├── clickhouse_writer.py
│   ├── schemas.py
│   └── Dockerfile
├── common/
│   └── features.py            # shared feature engineering (used by scorer + evaluator)
├── ml/
│   ├── train_isolation_forest.py
│   ├── scorer.py
│   └── evaluate.py            # precision/recall/F1 vs. z-score baseline
├── storage/
│   └── clickhouse_schema.sql  # scored_ticks, raw_ticks, pipeline_events
├── dashboard/
│   ├── app.py                 # SimulatedFeed + ClickHouseFeed, toggled by env var
│   ├── templates/index.html
│   ├── static/{css,js}/
│   └── Dockerfile
├── tests/
│   ├── test_windowing.py
│   └── test_evaluate.py
└── docs/
    ├── architecture.png
    ├── gen_architecture_diagram.py
    └── evaluation_results.md
```

## Getting Started

### Option A — dashboard only, no infra (fastest)

```bash
cd dashboard
pip install -r requirements.txt
python app.py
```

Open `http://127.0.0.1:5000`. Runs against `SimulatedFeed` — a background thread generating realistic ticks and scoring them live, no Kafka/ClickHouse needed.

### Option B — full pipeline

```bash
cp .env.example .env            # edit if needed
docker-compose up -d            # starts Kafka/Redpanda + ClickHouse
pip install -r requirements.txt

python producer/kafka_producer.py     # terminal 1
python consumer/stream_processor.py   # terminal 2
USE_CLICKHOUSE=true python dashboard/app.py   # terminal 3
```

### Regenerate the ML evaluation

```bash
python -m ml.evaluate
```

Writes fresh precision/recall/F1 numbers to `docs/evaluation_results.md`.

---

## What's stored, and why not everything goes to the same place

Three ClickHouse tables, each for a different purpose:

| Table | What it holds | Retention |
|---|---|---|
| `raw_ticks` | Every individual trade tick, before windowing | 7 days (high volume) |
| `scored_ticks` | Windowed aggregates + anomaly scores — the business data | 30 days |
| `pipeline_events` | Structured system/application events (consumer started, batch committed, anomaly flagged) — backs the dashboard's Event Log panel | 30 days |

**Deliberate choice: producer connection/reconnect events stay in local stdout logging, not ClickHouse.** Writing them to the database would mean the ingestion layer depends on storage being reachable — which defeats the reason Kafka sits between them in the first place. Infra-level logs like that are better handled by a log aggregator (e.g. shipping stdout to Loki/ELK) in a real deployment; only pipeline-relevant events the consumer/scorer produce (which the dashboard needs to display) go into `pipeline_events`.

## ML Evaluation

Real market data has no ground-truth anomaly labels, so evaluation uses a synthetic random-walk series with known, injected spikes (standard practice for this kind of validation) — see `ml/evaluate.py` for the exact method.

| Metric | Isolation Forest | Z-score baseline |
|---|---|---|
| Precision | 0.575 | 0.759 |
| Recall | 1.000 | 0.957 |
| F1 | 0.730 | 0.846 |
| False positive rate | 0.017 | 0.007 |

**Honest finding:** on this synthetic benchmark, the simple z-score baseline actually outperforms Isolation Forest on precision, F1, and false-positive rate — Isolation Forest wins only on recall (it catches everything, at the cost of more false alarms). This is reported as-is rather than hidden, because a defensible negative result is stronger evidence of evaluation rigor than a cherry-picked win. Full methodology and reproduction command in `docs/evaluation_results.md`.

## Design Decisions & Trade-offs

| Decision | Chosen | Alternative | Why |
|---|---|---|---|
| Broker | Kafka | Direct API polling | Decouples ingestion from processing; enables replay for re-scoring with new model versions |
| Storage | ClickHouse | Postgres + TimescaleDB | Columnar engine optimized for time-series aggregation at this write volume |
| Model | Isolation Forest (+ baseline comparison) | LSTM | Fast to train, interpretable, and — per the evaluation above — not obviously better than a much simpler baseline, which is itself a useful finding |
| Scoring granularity | Windowed aggregate | Every raw tick | Lower noise, cheaper inference |
| Dashboard | Flask + REST endpoints | Streamlit | Forces an explicit API layer between storage and presentation |

## Known Limitations

- No backpressure handling yet if ClickHouse writes fall behind the consumer — planned: bounded queue with drop-oldest policy.
- Isolation Forest is trained offline in batch; no online/incremental learning.
- Dashboard logs table is derived from `scored_ticks` (anomaly events only) rather than a dedicated structured log stream.
- With more time: PyFlink for true windowed stream processing instead of a plain consumer loop, and Flask-SocketIO for push-based (not polling) dashboard updates.

## Roadmap

- [x] Producer → Kafka → Consumer → ClickHouse, end to end
- [x] Dashboard ClickHouse backend (behind `USE_CLICKHOUSE`)
- [x] ML evaluation with baseline comparison
- [x] Unit tests + CI
- [ ] Backpressure handling / dead-letter topic
- [ ] Push-based dashboard updates via Flask-SocketIO
- [ ] Online/incremental anomaly model

---

## CI/CD Pipeline

**CI** (`.github/workflows/ci.yml`) runs on every push and pull request:
1. **Lint** — flake8, restricted to real errors (undefined names, syntax errors) rather than style nitpicks, so it fails builds for actual bugs, not formatting taste.
2. **Test** — full pytest suite with coverage reporting. Coverage is reported honestly, including the gaps (`ml/scorer.py` and `ml/train_isolation_forest.py` currently have no direct unit tests — the ML evaluation script exercises the underlying logic but isn't a substitute for unit-level tests of those two files).
3. **Docker build validation** — builds all three service images (producer, consumer, dashboard) to catch broken Dockerfiles before merge, without pushing anywhere.

**CD** (`.github/workflows/cd.yml`) runs on merge to `main`, and only after CI's `test` job has passed on that exact commit — it will not ship an image that hasn't passed the test suite. It builds and pushes all three service images to GitHub Container Registry (`ghcr.io`), tagged both `latest` and with the commit SHA for traceability.

To run the pushed images instead of building locally, update `docker-compose.yml`'s producer/consumer/dashboard entries from `build:` to `image: ghcr.io/<your-username>/realtime-ml-pipeline-<service>:latest` once you've pushed at least once.

## Pushing to GitHub

```bash
git init
git add .
git commit -m "Initial commit: real-time streaming pipeline with live ML scoring"
git branch -M main
git remote add origin https://github.com/<your-username>/realtime-ml-pipeline.git
git push -u origin main
```

Using GitHub CLI instead:

```bash
gh repo create realtime-ml-pipeline --public --source=. --remote=origin
git push -u origin main
```

Subsequent updates:

```bash
git add .
git commit -m "Description of changes"
git push
```
