# Logistics Demand & ETA Forecasting Platform

A bounded MLOps portfolio platform for NYC taxi zone demand and corridor trip duration, featuring a LangGraph Ops Copilot. The deployed free-cloud profile uses a historical January 2023 taxi sample; it does not forecast current city traffic. The local Docker Compose topology demonstrates the fuller streaming architecture.

**Stack**: Python 3.11+ · FastAPI · Streamlit · Feast · Aiven Kafka/PostgreSQL/Valkey (cloud) · Redpanda/PostgreSQL 16/Redis 7 (local) · DagsHub MLflow (cloud) · Prefect OSS · LangGraph · Caddy 2 · Docker Compose · GitHub Actions

---

## Architecture Map

```
logistics-forecasting-platform/
├── docs/                 # System architecture, ADRs (Decisions.md), component designs & runbooks
├── src/                  # Core application modules
│   ├── extract/          # Batch extractor for TLC Parquet data (src/extract/Dockerfile)
│   ├── transform/        # Stream consumer, validation, cleaning & normalization (src/transform/Dockerfile)
│   ├── features/         # Feast feature repository, entities & feature views
│   ├── training/         # Baseline, LightGBM/XGBoost training pipelines & MLflow logging
│   ├── serving/          # FastAPI prediction, feature lookup & health endpoints (src/serving/Dockerfile)
│   ├── agents/           # LangGraph Ops Copilot with four bounded, read-only Feast/PostgreSQL tools; local FAISS helper is not user-facing
│   ├── monitoring/       # Evidently AI data & prediction drift analysis
│   └── orchestration/    # Prefect flow definitions and schedules
├── ui/                   # Streamlit live map, monitoring dashboard & copilot chat (ui/Dockerfile)
├── infra/                # Infrastructure definitions and deployment helpers
│   ├── docker/           # Local Caddy reverse-proxy configuration
│   └── oracle-vm/        # Optional Oracle Cloud provisioning reference scripts
├── docker-compose.yml    # Local single-host reference topology
├── scripts/              # Bootstrap, diagnostics, verification, and training utilities
├── tests/                # Unit, integration, and contract tests (pytest)
├── .github/
│   ├── workflows/        # GitHub Actions CI/CD workflows (lint, test, deploy)
│   └── ISSUE_TEMPLATE/   # Milestone tracking issue template
├── .agents/              # Antigravity rules and agent customization
└── pyproject.toml        # Root dependency and tool configuration (uv, ruff, black, pytest)
```

---

## Ground Rules & Conventions

1. **Package & Environment Management**:
   - Use `uv` with a single root `pyproject.toml` managing project dependencies and dev tools.
   - Code formatting & linting: `black` and `ruff` configured in `pyproject.toml`, strictly checked in CI.
2. **Container Standards**:
   - Local service images use the Dockerfiles under `src/` and `ui/`; the free-cloud profile deploys selected services separately.
   - Keep local images compatible with supported development architectures where upstream images allow it.
3. **Database & Storage**:
   - Local Compose uses PostgreSQL 16; the managed cloud profile uses Aiven PostgreSQL 18. The cloud MLflow registry is DagsHub, not the local PostgreSQL `mlflow` schema.
   - Keep `raw`, `warehouse`, and `feast` schemas aligned with the active deployment profile.
   - Use precomputed numeric centroids (`centroid_lat`, `centroid_lon`) for taxi zones.
   - All predictions and monitoring reports must be logged to their respective tables (`predictions`, `monitoring_reports`).
   - FAISS RAG indexing is a local developer utility only. It is not registered with the live Copilot; live questions use the four operational tools documented in `docs/Agents.md`.
4. **Networking & Security**:
   - In local Compose, Caddy exposes ports `80` and `443`; internal services use the Docker bridge network.
   - The free-cloud profile uses managed providers and separate Render/Streamlit services with TLS; managed Aiven endpoints are not inside the local Docker bridge.
   - Secrets are loaded from `.env` locally and GitHub Actions secrets in CI; never commit credentials or hardcode tokens.
5. **Git Workflow**:
   - Follow branch strategy: `main` (protected), `dev` (milestone integration), `feature/<milestone>-<name>`.
   - Commit messages must follow Conventional Commits (`feat:`, `fix:`, `docs:`, `chore:`, `test:`).
   - PRs must link to milestone issues (`Closes #<id>` or `Relates to #<id>`). Details in [.agents/rules/conventions.md](.agents/rules/conventions.md).

---

## Working Principles & Agent Steering

- **Plan First**: Always formulate and verify an implementation plan before writing or refactoring non-trivial code.
- **Maintain Documentation Integrity**: Any architectural change or deviation from `docs/` MUST be recorded as a new ADR entry in `docs/Decisions.md`. Never silently drift from documentation.
- **Fail Fast & Explicit Errors**: Prefer explicit typed schemas (Pydantic / SQL DDL) and actionable error logs over defensive swallowing of exceptions.
- **Scope Discipline**: Implement the minimal vertical slice required for the current task/ticket. Do not prematurely build speculative features.

---

## Essential Commands

```bash
# Environment & Dependencies (uv)
uv venv
uv sync --all-extras


# Linting & Formatting
ruff check .
black --check .
black .              # auto-format

# Testing
pytest tests/ -v

# Local Docker Services
docker compose up -d          # Start full stack (or core infra)
docker compose up -d --build  # Rebuild and run updated images
docker compose logs -f <service>
docker compose down
```

---

## Documentation Pointers

- System Architecture & Flow: [docs/Architecture.md](docs/Architecture.md)
- Architectural Decision Records: [docs/Decisions.md](docs/Decisions.md)
- Database Schema & Tables: [docs/Database.md](docs/Database.md)
- Deployment & Compose Topology: [docs/Deployment.md](docs/Deployment.md)
- GitHub Milestones & CI/CD Setup: [docs/GitHub-Setup.md](docs/GitHub-Setup.md)
- Local Environment Setup: [docs/Environment-Setup.md](docs/Environment-Setup.md)
- Project Roadmap & Phases: [docs/Roadmap.md](docs/Roadmap.md)
