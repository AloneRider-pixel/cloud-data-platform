# Cloud Data Platform

[![CI](https://github.com/AloneRider-pixel/cloud-data-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/AloneRider-pixel/cloud-data-platform/actions/workflows/ci.yml)
[![CodeQL](https://github.com/AloneRider-pixel/cloud-data-platform/actions/workflows/codeql.yml/badge.svg)](https://github.com/AloneRider-pixel/cloud-data-platform/actions/workflows/codeql.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

End-to-end data-engineering reference platform for ingestion, orchestration, transformation, validation, and analytics.

## What runs on every push

Three CI jobs run on every push:

- **ingestion-tests** - verifies the synthetic dataset is deterministic, lints the code, and runs the suite with coverage. The suite is 16 test functions across `ingestion/tests/`.
- **dbt-validate** - installs dbt and validates the project. Be aware of the scope: `dbt/` has a project file, a profile and one macro, and no models. The Airflow tasks that call `dbt run --models staging` therefore have nothing to build until models are added. The orchestration is real; the transformation layer is a scaffold.
- **docker-build** - builds the ingestion and dashboard images.

The last run on the head of `main` passed all three. Suite sizes are test functions counted in the repository, not pass counts.

## What it demonstrates

- Paginated API, CSV, and event ingestion with validation and replay-safe loading.
- Incremental and idempotent processing.
- Airflow orchestration for batch and incremental workloads.
- Airflow-orchestrated data-quality checks and PostgreSQL warehouse schemas.
- Schema, freshness, reconciliation, and data-quality gates.
- Dockerized local infrastructure plus CI, CodeQL, dependency review, and Scorecard.

## Architecture

```mermaid
graph LR
    SRC[APIs / CSV / Events] --> ING[Python Ingestion]
    ING --> RAW[MinIO (S3-compatible)]
    RAW --> AIR[Airflow]
    AIR --> DBT[dbt]
    DBT --> WH[(PostgreSQL)]
    WH --> BI[Dashboard]
    ING --> Q[Quality Gates]
```

## Stack

| Layer | Technology |
|---|---|
| Ingestion | Python 3.11, Requests, Pandas, PyArrow |
| Orchestration | Apache Airflow |
| Transformation | dbt Core project scaffold (models are not included in this repository) |
| Object storage | MinIO locally (S3-compatible API; no AWS account used) |
| Warehouse | PostgreSQL |
| Quality | Pytest, Airflow data-quality DAG |
| Delivery | Docker, GitHub Actions |

## Repository map

```text
ingestion/
  src/extractors/
  src/loaders/
  src/validators/
  tests/
airflow/dags/
dbt/
warehouse/schemas/
dashboard/
scripts/
docs/
.github/workflows/
```

## Analytics dashboard

`dashboard/` is a Streamlit application that reads the warehouse directly and shows what the
pipeline produced, in four views:

| View | What it shows |
|---|---|
| Revenue Dashboard | revenue KPIs, the daily revenue trend, and revenue by category |
| Customer Analytics | customer KPIs, two distribution charts, and the top 10 customers by revenue |
| Pipeline Health | the last 20 pipeline runs with status, rows processed and rows loaded |
| Data Quality | the quality-gate results for the latest run |

**Stack:** Streamlit 1.68, Plotly 7.2, pandas and SQLAlchemy over PostgreSQL. It runs as its own
docker-compose service (`data-dashboard`) on port 8501.

**The data is generated, not real.** Every figure comes from this repository's own sample dataset,
produced deterministically by `scripts/generate_mock_data.py` and loaded through the ETL pipeline.
The customers, orders and revenue are synthetic; no real person or company is represented. The
dashboard says so on the page itself.

```bash
docker compose up -d
# then open http://localhost:8501
```

**Demo mode.** The dashboard also runs with no Postgres at all, which is how it is hosted for a
public link: if `dashboard/demo_warehouse.db` is missing it is built on first run by
`dashboard/build_demo_warehouse.py`, from the same data generator the mock API uses, into a SQLite
file the app attaches under the `raw`, `staging`, `analytics` and `metadata` names the SQL already
uses. Nothing about the queries changes. Set `DASHBOARD_MODE=postgres` to force the real warehouse.

```bash
pip install -r dashboard/requirements.txt
streamlit run dashboard/src/app.py   # builds the demo warehouse on first load
```

## Quick start

Prerequisites: Docker Compose and Python 3.11+.

```bash
git clone https://github.com/AloneRider-pixel/cloud-data-platform.git
cd cloud-data-platform
cp .env.example .env
docker compose up -d
```

Use MinIO for a local S3-compatible workflow. Provide real AWS credentials only when connecting to AWS.

## Verification

```bash
cd ingestion
ruff check src/
pytest tests/ -v --cov=src

cd ../dbt
dbt parse --profiles-dir .
dbt compile --profiles-dir .
```

CI also validates container builds, ingestion tests, dbt validation, CodeQL, dependency review, and Scorecard.

## Data-quality contract

A successful pipeline run means the configured validation gates passed. Preserve schema validation, row-count reconciliation, freshness controls, and idempotency when extending ingestion or transformation behavior.

## Reliability notes

Eventual consistency, partial ingestion, replay, and duplicate delivery are treated as normal failure modes. New loaders should make their write path replay-safe and observable rather than assuming one successful execution.

## Security

Keep cloud credentials outside source control. Review IAM scope, object-store permissions, database credentials, and ingestion boundaries together. CI uses immutable action references and least-privilege workflow permissions.

## Evidence policy

Runtime, throughput, freshness, quality, and cost claims require a named workload/dataset, environment, measurement method, sample/run count, and producing commit. Synthetic fixtures are not production benchmarks.

See [docs/evidence-policy.md](docs/evidence-policy.md).

## Documentation

- [Architecture](docs/architecture.md)
- [Data quality](docs/data-quality.md)
- [Verification](docs/verification.md)
- [Reviewer guide](docs/reviewer-guide.md)

## Contribution standard

Preserve data contracts and quality gates when changing ingestion schemas or orchestration. Add regression coverage for idempotency and reconciliation behavior.

## Roadmap

Lineage visualization, managed-cloud examples, a Snowflake adapter and reproducible benchmarks, and broader data-quality integrations.

## License

MIT
