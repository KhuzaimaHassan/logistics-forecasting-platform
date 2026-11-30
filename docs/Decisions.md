# Decisions

Architecture Decision Record (ADR) log. Each entry: context, decision, alternatives considered, consequences. New entries append to the bottom — never edit history, add a superseding entry instead.

---

## ADR-001: Geography — NYC data, geography-agnostic design

**Context:** Project builder is based in Karachi; initial instinct was to use Karachi data for local relevance.

**Decision:** Use NYC as the data source. Design zone/city identifiers as configuration, not hardcoded, so a second city is a data-mapping exercise rather than a rewrite.

**Alternatives considered:**
- Karachi real data — rejected. No open GTFS-realtime feed, no open real-time traffic-speed API, no open ride-hailing dataset. Would force synthetic data, undermining the "real production-grade data" goal.
- Karachi synthetic simulation (OSM road network + generated trips) — deferred, not rejected. Viable future extension once the NYC pipeline is proven; premature now.

**Consequences:** Data is not locally relevant to Pakistan, but the pipeline skills (ETL, streaming, feature store, CI/CD, agent layer) are geography-independent and transfer to any employer's data. Zone-config abstraction adds minor upfront design cost, paid back if a second city is ever added.

---

## ADR-002: Compute — Oracle Cloud Always Free over AWS/GCP

**Context:** Builder has prior hands-on experience with AWS EC2 and GCP, and asked why the plan defaulted to an unfamiliar provider.

**Decision:** Self-host the core stack (Redpanda, Postgres, Feast online store, MLflow) on a single Oracle Cloud Always Free Ampere A1 VM.

**Alternatives considered:**
- AWS EC2 — rejected as the primary host. Free tier is time-boxed: legacy accounts get 12 months from account creation, accounts created after July 2025 get a $200 credit expiring after 6 months. Not viable as a perpetual host for a project with no fixed end date.
- GCP e2-micro — rejected as the primary host. Always Free, but only 2 shared vCPU threads / 1GB RAM (US regions only) — not enough to co-host the full self-hosted stack.

**Consequences:** Oracle Always Free currently provides 2 OCPU / 12GB RAM / 200GB storage / 1 reserved public IP, perpetually free (Oracle reduced this from 4 OCPU/24GB in Aug 2026 — noted here since it's the kind of platform detail that will drift again). AWS/GCP free tiers remain usable for specific stateless managed services (e.g., Cloud Run, R2/S3 for backups) where a persistent VM isn't required.

---

## ADR-003: Streaming broker — self-hosted Redpanda over managed Kafka

**Context:** Needed a Kafka-API-compatible broker for the real-time layer.

**Decision:** Self-host a single-node Redpanda broker on the Oracle VM via Docker.

**Alternatives considered:**
- Upstash Kafka — discontinued by Upstash in 2025. No longer an option.
- Confluent Cloud / Redpanda Cloud (managed) — pay-as-you-go, not free-forever; unsuitable for an indefinite personal project.

**Consequences:** Full operational ownership of the broker (setup, monitoring, upgrades) — more work than a managed service, but demonstrates real streaming-infra skill and removes dependency on a third party's free-tier terms changing.

---

## ADR-004: Feature store — Feast over Hopsworks

**Context:** Builder has prior experience with Hopsworks from an earlier project.

**Decision:** Use Feast (open-source, self-hosted) for this project.

**Alternatives considered:**
- Hopsworks (managed free tier) — familiar tool, would reduce setup time, but ties the project to a specific vendor's free-tier terms and doesn't demonstrate the self-hosted/open-source path.

**Consequences:** More setup work (offline store on Postgres, online store on Redis, both self-managed) in exchange for full control and a second, distinct feature-store skill on the portfolio rather than repeating the same tool.

---

## ADR-005: Orchestrator — Prefect over Airflow/Dagster

**Context:** Needed a scheduler for batch ETL, feature materialization, training, and monitoring jobs.

**Decision:** Prefect Cloud free "Hobby" tier (1 workspace, 5 deployments, 500 min/month serverless compute — confirmed free-forever as of 2026).

**Alternatives considered:**
- Airflow (self-hosted) — heavier operational footprint on an already-constrained 2 OCPU/12GB VM.
- Dagster Cloud — comparable option, not chosen primarily for familiarity/consistency with prior project usage.

**Consequences:** Orchestration is decoupled from the Oracle VM's compute budget (Prefect Cloud runs the scheduler; work executions still happen on our infra via a Prefect worker). Free-tier deployment limit (5) means batch jobs need to be grouped thoughtfully rather than one deployment per task.

---

## ADR-006: UI — Streamlit over Next.js

**Context:** Builder has Next.js experience from a prior project (Quasar) and asked whether to reuse it here.

**Decision:** Streamlit as the primary UI for this project; Next.js deferred to an optional later polish phase.

**Alternatives considered:**
- Next.js — rejected as the *primary* UI. Adds a second real service to build/deploy/maintain without adding pipeline-engineering signal, which is this project's actual point.

**Consequences:** Faster path to a demoable UI (live prediction map, monitoring dashboard, agent chat) in Python, colocated with the model/agent code. A Next.js rebuild remains a cheap future upgrade given existing familiarity, not a blocker now.

---

## ADR-007: Model artifact durability

**Context:** MLflow tracking/registry runs on the Oracle VM; artifacts stored on VM disk are at risk if the VM is ever reclaimed or reset.

**Decision:** MLflow artifacts stored on VM block storage for active development; periodic backup to Cloudflare R2 (10GB free-forever tier) once the training pipeline stabilizes.

**Consequences:** Some risk window before backups are wired up (tracked as a Roadmap/Phase 3 follow-up task, not a blocker for early development). Verified 2026-09-01 — live upload of 262 real MLflow artifacts (10.82MB) to Cloudflare R2, confirmed via list_objects_v2. ADR-007 closed.


---

## ADR-008: Infra bootstrap conventions — PostGIS simplification, Caddy reverse proxy, and colocated Dockerfiles

**Context:** Phase 0 bootstrap required resolving ambiguity on spatial extensions, TLS reverse-proxy topology, and Dockerfile directory layout.

**Decision:**
1. **Spatial storage:** Use standard `postgres:16` image with `centroid_lat` / `centroid_lon` numeric fields on `taxi_zones` for UI map plotting. Defer PostGIS extension as unnecessary complexity for centroid-based zone aggregations.
2. **Reverse proxy:** Use Caddy (`caddy:2-alpine`) in Docker Compose as the single internet-facing gateway on ports 80/443 for zero-config automatic TLS, reverse-proxying to FastAPI and Streamlit over the internal Docker network. All other ports remain unexposed.
3. **Dockerfile organization & packaging:** Colocate Dockerfiles with service code (`src/<service>/Dockerfile`, `ui/Dockerfile`). Use a single root `pyproject.toml` managed via `uv` with multi-arch base images.

**Alternatives considered:**
- PostGIS (`postgis/postgis:16`) — heavier container and migration burden without functional benefit over centroid coordinates for v1.
- Nginx — requires manual certbot cron setup/renewal scripts on host; Caddy provides zero-touch Let's Encrypt TLS.
- Centralized `infra/docker/*.Dockerfile` — separates container build definitions from service code and dependencies.

**Consequences:** Leaner Docker topology, simpler database migrations, automatic HTTPS on public VM deployment, and modular service directories.

---

## ADR-009: Dependency management — scoped optional-dependency groups in pyproject.toml

**Context:** All runtime dependencies were initially defined in a single flat `dependencies` list in `pyproject.toml`. This caused every service container (e.g., lightweight serving API or UI dashboard) to install all 225+ dependencies across the entire stack (including heavy ML training libraries, Kafka consumers, and feature store engines), bloating image sizes and increasing build times.

**Decision:** Organize project dependencies into scoped `[project.optional-dependencies]` groups:
- `core`: Shared baseline dependencies (`pydantic`, `pydantic-settings`, `psycopg2-binary`, `sqlalchemy`, `redis`, `requests`, `python-dotenv`).
- `extract`: Data ingestion & extraction (`feast`, `pyarrow`, `pandas`, `numpy`).
- `transform`: Streaming transform & consumer (`kafka-python-ng`, `feast`, `pyarrow`, `pandas`, `numpy`).
- `serving`: FastAPI prediction & agent endpoints (`fastapi`, `uvicorn`, `feast`, `lightgbm`, `xgboost`, `mlflow`, `langgraph`, `langchain-core`, `faiss-cpu`).
- `ui`: Streamlit frontend (`streamlit`, `requests`, `pydeck`, `pandas`).
- `training`: Model training pipelines (`feast`, `lightgbm`, `xgboost`, `mlflow`, `pyarrow`, `pandas`, `numpy`).
- `monitoring`: Drift detection & orchestration (`evidently`, `prefect`, `pandas`).
- `dev`: Developer tooling (`pytest`, `pytest-asyncio`, `pytest-cov`, `ruff`, `black`, `httpx`).

Maintain a single unified `uv.lock` at the root for deterministic resolution, and configure each service Dockerfile to install strictly its required slices via `RUN uv sync --frozen --no-dev --extra core --extra <service-name>`.

**Alternatives considered:**
- Multiple independent `pyproject.toml` files per service — creates fragmented dependency management, version drift between services, and complex monorepo tooling.
- Single flat `dependencies` list — bloated containers (~88 unnecessary packages in serving/ui), longer CI build times, and larger container attack surfaces.

**Consequences:** Lean, isolated container images built from a single unified repository lockfile. CI continues to validate the entire dependency graph via full extras sync, while each deployed service runs only its necessary footprint.

---

## ADR-010: Database schema migrations — Alembic for raw and warehouse schemas

**Context:** Phase 1 requires managing schema evolution and table DDL for PostgreSQL (`raw` and `warehouse` schemas, including `taxi_zones`, `trips`, `loaded_months`, and `pipeline_runs`). A consistent, reproducible migration mechanism is needed across local development, CI automated testing, and Oracle VM container deployment.

**Decision:** Use Alembic (`alembic>=1.13.0`) as the schema migration tool, added to the `core` optional-dependencies group in `pyproject.toml`. Migrations are managed under an `alembic/` directory with standard linear revision history.

**Alternatives considered:**
- Plain versioned SQL scripts (`001_init.sql`, etc.) with a custom runner — simple, but lacks built-in version tracking tables (`alembic_version`), downgrade/rollback capabilities, branching detection, and programmatic integration with Python/SQLAlchemy test fixtures.
- Flyway / Liquibase — robust, but requires a JVM runtime or separate binary CLI inside container images, introducing unnecessary tool sprawl and image weight.

**Consequences:** Programmatic and CLI migration management using existing Python/SQLAlchemy tooling (`alembic upgrade head`). Migrations are version-tracked in PostgreSQL, idempotent, and testable directly within `pytest` harnesses using temporary test schemas or in-memory fixtures.

---

## ADR-011: Temporary representative taxi zone centroids and technical debt tracking

**Context:** Initial bootstrapping of `warehouse.taxi_zones` uses representative centroid coordinates (`centroid_lat`, `centroid_lon`) scoped strictly to UI map rendering. Replacing these with exact shapefile polygon centroids computed via `shapely`/`pyproj` against official TLC GeoJSON boundaries requires dedicated geospatial dependencies.

**Decision:** Maintain representative coordinates in `src/extract/zones_reference.py` for UI map visualization, explicitly scoped away from spatial distance calculations. Track polygon centroid derivation from official TLC shapefiles as technical debt to be resolved before Phase 9 polish at the latest.

**Alternatives considered:**
- Adding heavy geospatial dependencies (`geopandas`, `shapely`, `pyproj`) to the core dependency group immediately — adds container weight and build overhead before live geometric polygon processing is required.
- Blocking Phase 1 ETL pipeline development — unnecessary block on core batch extraction, cleaning, and database loading.

**Consequences:** Enables unimpeded development of Phase 1 ETL pipelines and Streamlit map layouts while explicitly tracking geospatial centroid refinement as technical debt.

**Status / Retried Check:** Retried the Socrata GeoJSON fetch for dataset `d3c5-ddgc` (`https://data.cityofnewyork.us/api/geospatial/d3c5-ddgc?method=export&format=GeoJSON`) via `urllib.request`. The endpoint returned `HTTP Error 404: Not Found` (endpoint deprecated/removed by provider). ADR-011 stands as written; centroid refinement remains tracked as technical debt.

---

## ADR-012: Orchestration engine upgrade — Prefect 3.x and work-pool/worker deployment model

**Context:** Phase 1 (M1-4) introduces batch ETL flow orchestration, and Phase 8 will introduce scheduled model retraining and Evidently AI data drift monitoring. ADR-005 established Prefect Cloud as the orchestrator. Prefect 3.x refactors orchestration around work pools (`work-pool`) and process/docker workers (`prefect worker start --pool ...`), deprecating legacy Prefect 2.x agent/block patterns.

**Decision:** Standardize on Prefect 3.x (`prefect>=3.0.0`) and adopt the unified work-pool / worker deployment model with a default work pool (`default-agent-pool`). Build a dedicated `prefect-worker` container image (`src/orchestration/Dockerfile`) containing application dependencies and source modules (`src.extract`, `src.transform`, `src.common`).

**Alternatives considered:**
- Legacy Prefect 2.x agent/block deployment (`prefect agent start`) — deprecated in Prefect 3.x, leads to technical debt and incompatibility with future Prefect Cloud workspace updates.
- In-process cron triggers inside FastAPI / Streamlit — couples orchestration directly to UI/API lifecycle, lacks execution logs, retry state tracking, and cloud observability.

**Consequences:** Locks in a consistent flow deployment pattern (`flow.deploy(...)` / `prefect.yaml`) across batch ETL (Phase 1), feature materialization (Phase 2), model training (Phase 3), and Evidently drift monitoring (Phase 8). The worker runs as a dedicated service in `docker-compose.yml` polling `default-agent-pool` for scheduled flow runs.

---

## ADR-013: Feast registry backend — PostgreSQL SQL registry (feast schema)

**Context:** Phase 2 introduces Feast as the feature store. Feast requires a central registry to store and synchronize entity and feature view definitions across offline training pipelines, background materialization workers, and online serving APIs.

**Decision:** Use Feast's native SQL Registry backend (`registry_type: sql`) pointed to the shared PostgreSQL 16 database under the `feast` schema (`postgresql+psycopg2://...`).

**Alternatives considered:**
- File-based SQLite / Protobuf registry (`data/registry.db`) — rejected. In multi-container Docker topologies, file-based registries require mounting shared volumes across multiple containers, introducing file-locking contention, write race conditions, and cache invalidation lag during simultaneous read/write operations.
- Remote Object Storage registry (Cloudflare R2 / AWS S3) — rejected. Introduces external network latency and third-party credential dependencies to every local feature lookup and container startup, unnecessary for a single-host colocated stack.

**Consequences:** The feature registry is centralized in PostgreSQL, transactional, concurrent, and directly accessible by all containers over the internal Docker network (`logistics-net`). Reuses existing PostgreSQL resources within the single-VM budget without adding operational complexity.

**Driver Note (psycopg2 vs. psycopg3):** Feast's PostgreSQL offline store (`feast.infra.offline_stores.contrib.postgres_offline_store`) specifically mandates `psycopg` 3 (`psycopg[binary,pool]>=3.1.0`) for connection pooling and PostgreSQL type conversion. The rest of the project's SQLAlchemy and Alembic models continue using `psycopg2-binary` via `postgresql+psycopg2://`. Maintaining both drivers in `pyproject.toml` is a deliberate, explicit accommodation of Feast's internal requirements alongside the established SQLAlchemy stack.


---

## ADR-014: Feature definition — origin_zone_demand_pressure as raw rolling count

**Context:** `Feature-Store.md` defined `origin_zone_demand_pressure` as a linkage feature for `corridor_duration_features` (corridor trip duration prediction) derived from origin zone demand. An open question existed regarding whether this value should be the prediction output of the demand forecast model or the raw rolling pickup count from `zone_demand_features`.

**Decision:** Formally define `origin_zone_demand_pressure` as the raw rolling pickup count (`pickup_count_last_15m` / `pickup_count_last_1h`) of the origin zone from `zone_demand_features`, not model-predicted demand.

**Alternatives considered:**
- Model-predicted demand (output of the demand model) — rejected. Introduces a circular dependency where training the duration model requires historical inference logs or re-evaluating the demand model across all historical training timestamps. Any retraining or architecture update of the demand model would invalidate all historical duration training datasets. Furthermore, online serving would require chained synchronous model inferences, increasing prediction latency and failure modes.

**Consequences:** Eliminates circular model dependencies, prevents training-time data leakage, and ensures point-in-time correctness during historical feature extraction. At inference time, `origin_zone_demand_pressure` is a direct sub-10ms key lookup in Redis from `zone_demand_features`.

---

## ADR-015: Historical offline feature aggregation — 1-hour row grain with time-windowed incremental range compute and 7-day lookback buffer

**Context:** Phase 2 introduces historical feature aggregation tables (`warehouse.zone_demand_features_hourly` and `warehouse.corridor_duration_features_hourly`) in PostgreSQL to serve as Feast offline store sources. We need to establish the row granularity (1-hour vs. 15-minute) and execution strategy (unconditional full recompute vs. parameterized time-windowed range compute).

**Decision:**
1. **1-Hour Timestamp Row Grain (`HH:00:00` UTC):** Store offline features at 1-hour snapshot intervals. Each hourly row contains both 15-minute rolling metrics (`pickup_count_last_15m`, `avg_duration_last_15m` representing the window $[T-15\text{m}, T]$) and multi-scale rolling metrics (`1h`, `24h`, `7d`).
2. **Parameterized Time-Windowed Range Compute (with 7-Day Lookback Buffer):** Compute aggregations over target time ranges $[T_{\text{start}}, T_{\text{end}}]$ by querying raw trips from $[T_{\text{start}} - 7\text{ days}, T_{\text{end}}]$. Results are written idempotently using PostgreSQL `ON CONFLICT (...) DO UPDATE`.
3. **Multi-Scale Anti-Leakage Gating:** `zone_demand_features_hourly` strictly gates rolling windows on `pickup_datetime <= T`; `corridor_duration_features_hourly` strictly gates rolling duration statistics on completed trips where `dropoff_datetime <= T`.

**Alternatives considered:**
- **15-minute row grain:** Rejected for offline storage. Inflates table cardinality 4x (~800k zone rows/month and ~6M corridor rows/month), straining PostgreSQL buffer cache and memory budgets (ADR-002) without offering distinct prediction targets, since the models forecast hourly demand and ETA.
- **Unconditional full-history recompute on every ETL run:** Rejected. Scales at $O(\text{all time})$; as historical data expands past 30M+ trips, full Cartesian joins will cause CPU thrashing and memory exhaustion on the single-host VM.

**Consequences:**
- Avoids 4x storage bloat (~196k zone rows and ~1.5M corridor rows per month) while maintaining complete schema and feature definition parity with online feature views.
- **Training Sampling Constraint:** Training dataset generators (Phase 3) must sample observation timestamps at hour boundaries (`HH:00:00` UTC) to prevent sub-hour feature snapshot staleness during Feast point-in-time joins.

---

## ADR-016: Training dataset generation — Grid-based demand sampling, active-corridor duration sampling, and 7-day holdout time split

**Context:** Phase 3 introduces model training pipelines for zone demand and corridor trip duration (ETA). We need to formalize:
1. What determines the entity observation rows `(entity, event_timestamp)` passed to Feast's `store.get_historical_features(entity_df=...)`?
2. How ground-truth targets are computed without data leakage?
3. How train and validation splits are partitioned across time?

**Decision:**
1. **Demand Dataset Sampling Strategy (Full Spatial-Temporal Grid):**
   - Sample every NYC taxi zone ($Z \in \{1 \dots 263\}$) at every hour boundary ($T \in \{\text{HH:00:00 UTC}\}$) over the effective training range.
   - **Rationale:** Constructing a complete Cartesian grid $\text{Zone} \times \text{Hour}$ ($263 \times 576 = 151,488$ rows for Jan 8–31) explicitly preserves zero-demand observations in low-volume zones, eliminating survivorship bias where models only train on zones with active trips.
2. **Corridor Duration Dataset Sampling Strategy (Active Corridor-Hours Grid, Pickup-Anchored Target Window):**
   - Sample active corridor-hours $(C, T)$ where $\ge 1$ trip departed (i.e. `pickup_datetime` $\in [T, T+1\text{h})$) on corridor $C$.
   - **Pickup-Anchored Target Alignment:** Both demand and duration targets are strictly pickup-anchored: $Y_{\text{demand}}$ counts pickups departing in $[T, T+1\text{h})$, and $Y_{\text{duration}}$ is the mean duration (in seconds) of trips departing in $[T, T+1\text{h})$, matching the serving semantics of `/predict/eta` in `API.md` (which forecasts expected duration for a trip starting at prediction time $T$).
   - **Feature Gating Stays Separate:** Historical feature values at observation timestamp $T$ remain strictly anti-leakage gated per ADR-015: `zone_demand_features` gate on `pickup_datetime <= T`, while `corridor_duration_features` gate on completed trips with `dropoff_datetime <= T`.
   - **Rationale:** A full Cartesian grid of $263 \times 263 = 69,169$ corridors $\times 576$ hours generates 39.8M rows where >95% are empty. Filtering to active corridor-hours bounds dataset cardinality (~100k–300k rows) while ensuring robust duration targets.
   - **Target ($Y_{\text{duration}}$):** Mean trip duration in seconds for trips on corridor $C$ with `pickup_datetime` in $[T, T+1\text{h})$.

3. **7-Day Lookback Buffer:**
   - Reserve the first 7 days of available historical data (Jan 1–7, 2023) strictly as a lookback feature window. Training observations begin at `2023-01-08 00:00:00 UTC` so that `pickup_count_same_hour_last_week` is 100% observed without null imputation artifacts.
4. **Time-Based Train / Validation Split:**
   - **Train partition:** `2023-01-08 00:00:00` to `2023-01-24 23:59:59` UTC (17 days, ~70% of dataset).
   - **Validation partition:** `2023-01-25 00:00:00` to `2023-01-31 23:59:59` UTC (7 full days = 1 complete weekly cycle, ~30% of dataset).
   - **Rationale:** Strict chronological splitting prevents temporal data leakage inherent in random cross-validation. Evaluating on a full 7-day holdout guarantees balanced representation of all days of the week and intraday seasonality.

**Alternatives considered:**
- **Random K-Fold splitting:** Rejected. Randomly partitioning time-series rows leaks future seasonal patterns and autocorrelation into the training set, producing over-optimistic evaluation metrics that fail in live production.
- **Sparse demand sampling (only hours with pickups > 0):** Rejected. Skews the model's loss landscape toward over-predicting demand in quiet residential or outer-borough zones during late night/early morning hours.

**Consequences:** Clean, reproducible, point-in-time correct training datasets aligned with Feast's hourly offline feature grain, zero feature leakage, and realistic out-of-time validation metrics.

---

## ADR-017: Cyclical Harmonic Encodings & Log1p Target Transformation for Corridor Duration Regression

**Context:** During baseline evaluation (M3-3), two data/modeling characteristics were discovered:
1. **Hour & Day Boundary Discontinuity:** Integer `hour_of_day` (0–23) and `day_of_week` (0–6) treat 23:00 and 00:00 as maximally distant (distance 23) despite being adjacent in real time.
2. **Right-Tail Duration Distortion:** Trip duration has an extreme heavy right-tail distribution ($p_{50}=698\text{s}$, $p_{99}=3,428\text{s}$, max $86,388\text{s}$) due to rare overnight unclosed-meter shift anomalies (~0.088% of trips). Standard $L_2$ regression on raw seconds generates gradient magnitudes $> 1.7 \times 10^5$, pulling tree leaf predictions upward and distorting normal 10–30 minute trip ETA predictions.

**Decision:**
1. **Continuous Cyclical Harmonic Encodings:**
   - Add sine and cosine features: $\sin(2\pi h / 24)$, $\cos(2\pi h / 24)$, $\sin(2\pi d / 7)$, $\cos(2\pi d / 7)$.
   - Preserves smooth cyclical continuity across midnight and week boundaries without arbitrary split boundaries.
2. **Corridor Categorical Feature Extraction:**
   - Parse `pickup_zone_id` and `dropoff_zone_id` from composite `corridor_id` (e.g. `161_236`) and treat them as categorical features in LightGBM, allowing tree partitions to learn zone-specific origin/destination bias.
3. **Log1p Duration Target Transformation:**
   - Train the corridor ETA model on log-transformed targets $y_{\text{log}} = \ln(1 + \text{duration\_sec})$.
   - Invert predictions during evaluation and serving via $\hat{y} = \max(60.0, \exp(\hat{y}_{\text{log}}) - 1.0)$, respecting the 60s physical minimum trip duration floor.
   - Compute all validation metrics (MAE, RMSE, WAPE, MedAE) in **original seconds** against ground truth $y_{\text{val}}$ for direct, unskewed comparison against baseline benchmarks.
4. **Standardized Integer Categorical Domain (Phase 5 Alignment Addendum):**
   - Standardize `pickup_zone_id`, `dropoff_zone_id` (in `train_duration.py`), and `zone_id` (in `train_demand.py`) to an explicit `pd.Categorical` type indexed across all 263 active TLC taxi zones (`ACTIVE_ZONE_CATEGORIES = list(range(1, 264))`).
   - Previously, M3-4 extracted corridor origin/destination zones as string categories (e.g. `['161', '236']` via string split) and dynamically inferred demand categories from training slice subsets. This caused LightGBM at serving time to treat incoming integer zone categories as unseen categories, falling back to default tree leaves.
   - Aligning both training scripts to `pd.Categorical(..., categories=list(range(1, 264)))` ensures identical categorical code indexing across offline training and online serving. Future model retrains will learn partition splits over this standardized integer domain, preventing serving-time leaf degradation.

**Consequences:**
- Variance-stabilized target distribution, eliminating outlier-induced gradient skew.
- Inherent physical guarantee of positive duration predictions ($\hat{y} \ge 60.0\text{s}$).
- Demonstrated $+39.09\%$ MAE reduction (278.35s vs 456.95s) on the 256k-row validation split.
- Guaranteed category alignment between training and serving matrices: LightGBM tree nodes correctly partition across all 263 active integer TLC taxi zones without unseen-category routing anomalies. Future retrained models will exhibit subtle split threshold shifts compared to M3-4's string-encoded prototypes due to strict integer indexing.

---

## ADR-018: Real-Time Online Feature Store Updates — Feast Push API with Tightened Incremental Materialization Reconciliation

**Context:** In Phase 4, the real-time layer introduces streaming trip events and external data feeds (traffic, transit, weather) over Redpanda. Online inference endpoints (`/predict/demand`, `/predict/eta` in Phase 5) require up-to-date feature values in the Redis online store. We must decide how streaming events update the online feature store: direct Feast push API (`store.push()`) vs. tightened batch materialization (`materialize_incremental()`) schedule.

**Decision:**
1. **Sub-Second Streaming Push Path (Feast Push API):**
   - The stream consumer validates incoming events, updates short-window aggregations in memory/Redis, and immediately pushes updated feature vectors into the Redis online store via Feast's Push API (`store.push(feature_view_name, df, to=PushMode.ONLINE)`).
   - This provides instantaneous sub-second feature freshness for online inference endpoints without waiting for batch processing intervals.
2. **Batch Reconciliation Path (Scheduled Incremental Extraction & Materialization):**
   - A scheduled Prefect flow (`realtime_reconciliation_flow.py`) executes an incremental offline aggregation step (`src/features/offline_extractor.py` on the recent sliding window $[T - \text{lookback}, T]$) against `warehouse.trips` **prior** to invoking `store.materialize_incremental()`.
   - This ensures newly-ingested live/replay trips are properly aggregated into `warehouse.zone_demand_features_hourly` and `warehouse.corridor_duration_features_hourly`, preventing `materialize_incremental()` from overwriting fresh pushed values with stale offline data.
   - Separate Feast Feature View namespaces (e.g. `zone_demand_features_push` for streaming push metrics and `zone_demand_features_hourly` for deep lag features) ensure streaming and batch features coexist cleanly in the Redis online store.
3. **At-Least-Once Delivery & Idempotency:**
   - The stream consumer commits Redpanda consumer offsets only after both the PostgreSQL write (`warehouse.trips`) and the Redis feature push succeed.
   - Deduplication is guaranteed at the database layer using deterministic 64-bit BigInteger `trip_id` (`ON CONFLICT (trip_id) DO NOTHING`).


**Alternatives considered:**
- **Pure Push Only (No Materialization Reconciliation):** Requires keeping extensive multi-day rolling state in stream consumer memory to calculate cold 7-day lag features, risking state loss and memory bloat on container restarts.
- **Pure Materialization Only (Tightened Schedule):** Creates an unavoidable 1–5 minute latency delay before new trip completions are visible in Redis, making the online store lag behind fast-moving demand spikes.

**Consequences:**
- Sub-second feature freshness for real-time model inference.
- Guaranteed long-term feature consistency and resilience against streaming worker restarts through regular batch reconciliation.

---

## ADR-019: MTA Transit Congestion Proxy — Subway Alerts JSON vs. Protobuf Vehicle Positions

**Context:** In Phase 4 (M4-2), external streaming feeds are ingested to provide live contextual signals for road traffic and corridor trip duration (ETA) forecasting. Transit data was specified as a congestion proxy (transit bunching/delays correlate with roadway congestion). The MTA developer portal exposes both raw GTFS-Realtime Protocol Buffer (Protobuf) feeds for vehicle coordinates/trip updates and a REST JSON feed for subway service alerts and line status (`/camsys%2Fsubway-alerts.json`).

**Decision:** Ingest the MTA Subway Alerts REST JSON endpoint directly (`https://api-endpoint.mta.info/Dataservice/mtagtfsfeeds/camsys%2Fsubway-alerts.json`) rather than compiling and decoding raw GTFS-RT Protobuf vehicle position binaries.
1. **Direct Signal Alignment:** The ETA forecasting model needs line-level transit delays and congestion severity (`delay_seconds`, `congestion_level`, `current_status`), which the alerts JSON feed supplies directly per subway line (`route_id`).
2. **Operational Simplicity & Dependency Hygiene:** Avoids introducing `gtfs-realtime-bindings` or custom Protobuf compilation pipelines (`google.protobuf` stubs) and complex coordinate-to-schedule reverse-matching algorithms on the single-host VM.
3. **Topic Payload Contract:** The stream consumer and Redpanda topic `transit.positions` carry normalized transit delay and congestion state (`route_id`, `stop_id`, `delay_seconds`, `congestion_level`, `recorded_at`).

**Alternatives considered:**
- **Raw GTFS-RT Protobuf Vehicle Positions (`gtfs-realtime.proto`):** Provides raw train coordinate points and stop sequence IDs. Requires adding compiled Protobuf bindings, decoding binary streams every 30s, and maintaining static GTFS schedule tables to infer train delays from coordinate timestamps — substantial compute and dependency complexity for an indirect congestion proxy when direct traffic speed readings (`traffic.snapshots` from Socrata) already provide primary roadway speed data.
- **Dropping Transit Feed Entirely:** Transit delay status provides useful multimodal congestion context during subway signal disruptions that cause surface road spillover.

**Consequences:** Clean, maintainable, lightweight JSON ingestion with zero Protobuf compiler dependencies. Payload accurately delivers line-level delay and congestion severity directly to `transit.positions` and `warehouse.transit_snapshots`.

---

## ADR-020: Online Serving Architecture — MLflow Model Lifecycle, Startup Loading, Batch Inference Contracts, 60s Prediction Caching, and Degraded Fallbacks

**Context:** In Phase 5, the online serving layer exposes low-latency HTTP prediction endpoints (`/predict/demand`, `/predict/eta`) and feature/health inspection endpoints (`/features/*`, `/health`, `/pipeline/status`) via FastAPI, reading real-time feature vectors from the Feast Redis online store and serving predictions from trained LightGBM models registered in MLflow. Four core architectural design decisions must be established:
1. Model loading and in-memory caching at startup, lifecycle for picking up newly-promoted models, and MLflow registry stage API verification.
2. Batch endpoint support and exact request/response shapes for demand and ETA predictions (closing the open question in `docs/API.md`).
3. Concrete prediction caching time-to-live (TTL) in Redis.
4. Feature-unavailable response contract when `FeastOnlineClient.get_online_features()` returns `cache_hit=False` (addressing the behavior proven in M2-4).

**Decision:**

1. **Model Loading at Startup & Lifecycle (Deferring Hot-Reload to Phase 6):**
   - **Startup Eager Load:** On FastAPI startup (`lifespan` handler), `ModelLoader` connects to the MLflow tracking server, queries the Model Registry for active `Production` stage versions of `demand_lightgbm_model` and `corridor_duration_lightgbm_model`, loads the model artifacts into memory, and performs a warmup evaluation. If MLflow is temporarily unreachable, it logs a warning and loads local baseline models (`src/training/baseline.py`) as a graceful fallback.
   - **Newly-Promoted Model Pickup (Container Restart):** In Phase 5, picking up a newly-promoted model is handled simply and reliably via container restart (`docker compose restart serving` or redeployment via CI/CD), which `Deployment.md` already specifies. This avoids premature complexity (managing staging slots, atomic pointer swapping under concurrent inference, and in-flight request drains) before the automated retraining and drift pipeline exists.
   - **Deferred to Phase 6:** Zero-downtime atomic hot-reload (`POST /models/reload` or webhook-driven reloading) is formally tracked as a design item for Phase 6 (CI/CD & Retraining Automation), where retraining orchestration (`prefect` flow + deploy hooks) actually lives.
   - **MLflow Registry API Confirmation:** Verified against the pinned MLflow version (`mlflow>=2.11.0` in `pyproject.toml`, resolved to `3.15.1` in `uv.lock`): `MlflowClient.transition_model_version_stage` and `MlflowClient.get_latest_versions(..., stages=['Production'])` remain fully functional and supported. Because `src/training/pipeline.py` explicitly promotes models to `stage="Production"`, `ModelLoader` targets `stages=["Production"]` directly without needing speculative alias dual-querying.

2. **Batch Endpoint Support & Request/Response Contracts:**
   - To support high-cardinality UI map rendering (all 263 active NYC taxi zones and top corridors) without incurring hundreds of sequential HTTP roundtrips, the service exposes dedicated batch POST endpoints alongside single-entity GET endpoints:
     - **Demand Batch (`POST /predict/demand/batch`):**
       - Request: `{"zone_ids": [161, 236, ...], "horizon_minutes": 15}`. If `zone_ids` is empty or omitted, defaults to all 263 active TLC zones.
       - Vectorized Processing: Executes a single vectorized Redis lookup via `FeastOnlineClient.get_zone_demand_features(zone_ids)` (single Redis MGET) and scores the entire feature matrix in a single C++ LightGBM `predict()` call.
       - Response: Returns a list of per-zone predictions with `status`, `cache_hit`, and model metadata.
     - **ETA Batch (`POST /predict/eta/batch`):**
       - Request: `{"corridors": [{"origin_zone_id": 161, "dest_zone_id": 236}, ...]}`.
       - Vectorized Processing: Performs batched corridor and zone feature lookups and evaluates log1p duration predictions in a single matrix pass, inverting via $\hat{y} = \max(60.0, \exp(\hat{y}_{\text{log}}) - 1.0)$.
       - Response: Returns an array of corridor ETA predictions in seconds and minutes.

3. **Concrete 60-Second Prediction Caching TTL & Degraded Cache-Bypass Policy:**
   - **Genuine Materialized Predictions (`cache_hit=True`, `status="ok"`):** Cached in Redis (with in-memory LRU fallback) using a fixed **60-second (60s)** TTL.
     - Cache keys follow the schema `pred:demand:{zone_id}:{horizon_minutes}` and `pred:eta:{origin_zone_id}:{dest_zone_id}`.
     - Rationale: While historical TLC batch features step at 15-minute intervals, streaming traffic speed updates, transit delays, and weather snapshots arrive at 10–60s intervals via Redpanda. A 60s TTL prevents duplicate inference stampedes when dashboards or multiple users refresh simultaneously, reduces p99 endpoint latency to sub-2ms, and guarantees prediction freshness stays bounded within 1 minute of live real-world updates.
   - **Degraded Responses (`cache_hit=False`, `status="degraded_fallback"`):** MUST NOT be cached in the prediction cache (zero-TTL / cache write bypass).
     - Rationale: A degraded response indicates unmaterialized or cold feature state in the online store. Holding a degraded prediction in the cache for 60 seconds would create an artificial 1-minute blindspot where incoming sub-second stream pushes from Redpanda or newly run reconciliation batches would be ignored by serving clients. By bypassing cache write for degraded responses, the very next client request immediately transitions from `degraded_fallback` to `status: ok` as soon as fresh features land in the online store.

4. **Feature-Unavailable Response Contract (Degraded Fallback on Cache Miss):**
   - In M2-4, `FeastOnlineClient` establishes that when an entity has never been materialized or its Redis TTL has expired, `get_online_features()` returns `cache_hit=False` with `None` fields rather than raising an error.
   - **Invalid Entity ID ($< 1$ or $> 265$):** Returns **HTTP 404 Not Found** (`{"error": "ZoneNotFound", "detail": "Zone ID 999 does not exist"}`).
   - **Valid Entity but Online Features Missing (`cache_hit=False`):** Returns **HTTP 200 with degraded status metadata** and a **genuine, non-zero prediction** computed by feeding the imputed feature vector (calendar harmonics calculated from current UTC time + zero rolling counts + zone base categorical encoding) directly into the LightGBM booster:
     ```json
     {
       "zone_id": 263,
       "horizon_minutes": 15,
       "predicted_pickups": 4.2,
       "status": "degraded_fallback",
       "cache_hit": false,
       "warning": "Real-time features unavailable in Redis; model inferred using default/historical feature imputation.",
       "model_version": "1",
       "as_of": "2026-09-08T15:30:00Z"
     }
     ```
   - **Rationale:** Imputed inference is NOT a hardcoded 0.0 placeholder; the LightGBM model naturally accounts for zone-level baselines and time-of-day/day-of-week seasonality even when short-term rolling trip counters are cold. Returning HTTP 503 or 404 for quiet zones would crash frontend dashboards and agent tool calls. HTTP 200 with explicit degraded status metadata allows clients to render best-effort baseline predictions while displaying visual warning badges to operators.
   - **HTTP 503 Service Unavailable** is strictly reserved for fatal serving failures where both the primary MLflow model and the local baseline fallback fail to execute.

**Consequences:**
- Sub-5ms cached response latency, sub-20ms uncached single-entity latency, and sub-50ms full-city batch latency.
- Lean, robust startup model loading in Phase 5 without speculative hot-reload machinery; atomic reload tracked cleanly for Phase 6.
- Direct alignment with verified MLflow 3.x Production stage registry API.
- Genuine model predictions on imputed features during feature cache misses with clear degradation metadata.
- Clean contract separation between non-existent entities (HTTP 404), unmaterialized features (HTTP 200 degraded), and system outages (HTTP 503).

---

## ADR-021: Retraining Orchestration — Prefect Flow vs. GitHub Actions Cron

**Context:** Periodic retraining of the LightGBM demand and corridor duration models requires extracting trip batches from the PostgreSQL warehouse, materializing Feast offline features, computing training/validation splits, training gradient boosted decision trees, logging runs and artifacts to MLflow, executing model promotion safety checks, and backing up model artifacts to Cloudflare R2. We need to decide whether to trigger and orchestrate this automated retraining pipeline via GitHub Actions scheduled workflows (`schedule: cron`) or a dedicated Prefect flow scheduled on Prefect Cloud.

**Decision:** Orchestrate retraining via a Prefect flow (`retraining_flow` in `src/orchestration/flows/retraining_flow.py`) scheduled via Prefect Cloud and executed on our dedicated worker/host, rather than GitHub Actions cron.

**Alternatives considered:**
- GitHub Actions cron workflow — rejected. GitHub-hosted runners have strict resource bounds (2 vCPUs, 7GB RAM, 6-hour execution limits) and lack private network access to internal PostgreSQL and MLflow services without insecurely exposing database ports to the public internet or managing fragile SSH/WireGuard tunnels. Heavyweight dataset transformations and ML training in ephemeral CI runners also incur queuing delays and flakiness.
- Cron job on host directly — rejected. Raw cron lacks execution history, task retry policies, failure alerting, parameterization, and centralized UI observability.
- Airflow / Dagster — rejected per ADR-005. Prefect Cloud is already established as the platform's scheduler.

**Consequences:** Model retraining executes with direct local network connectivity to the PostgreSQL warehouse, Feast offline store, and MLflow tracking server. Prefect Cloud provides centralized execution tracking, run alerts, native task-level retries, and failure triage. GitHub Actions remains strictly focused on software CI/CD (linting, testing, Docker Buildx caching, and deploy-on-merge automation).

**Model Promotion Safety Gate & Hurdle Rate Specification:**
- **Gate Contract:** Retraining must never unconditionally replace the active `Production` model. A candidate model is promoted to `Production` stage if and only if it simultaneously satisfies:
  1. $\text{MAE}_{\text{cand}} \le \text{MAE}_{\text{baseline}}$ (beats naive baseline).
  2. $\text{MAE}_{\text{cand}} \le \text{MAE}_{\text{prod}} \times (1.0 - \text{min\_improvement\_pct})$ (beats current production model by at least the hurdle rate).
- **Default Hurdle Rate:** `min_improvement_pct = 0.02` (2.0% reduction in MAE).
- **Rationale for 2.0% Default:** Retraining gradient boosted decision trees on tabular trip data introduces subtle run-to-run metric variance ($\pm 0.3-0.8\%$) resulting from multithreaded tree splitting, stochastic feature subsampling, and floating-point non-associativity. A 0.0% threshold causes "false champion" churn where models are repeatedly promoted solely due to random seed jitter. Requiring a 2.0% error reduction guarantees that promotion reflects genuine, statistically meaningful model improvements on fresh data.
- **Degraded Outcome:** If a candidate model fails either condition, it is transitioned to `Staging` with an explicit reason logged, leaving the existing `Production` model untouched in serving.

---

## ADR-022: Drift-Triggered Retraining Deferred to Phase 8 (Evidently AI)

**Context:** The initial roadmap outline for Phase 6 described a "scheduled/drift-triggered retrain workflow". We need to define the exact scope boundaries between Phase 6 (CI/CD & Retraining Automation) and Phase 8 (Monitoring with Evidently AI).

**Decision:** Phase 6 delivers the scheduled retraining pipeline (weekly off-peak cron via Prefect) and the model promotion safety gate. Drift-triggered retraining (triggering a retraining run automatically when data or prediction drift exceeds statistical thresholds) is explicitly deferred to Phase 8.

**Alternatives considered:**
- Implement mock drift triggers in Phase 6 — rejected. Introducing synthetic drift thresholds or stubbed drift monitors before Evidently AI is implemented violates vertical slicing and creates technical debt.
- Defer all retraining orchestration to Phase 8 — rejected. Automated retraining and model promotion gates are core MLOps CI/CD deliverables. Establishing a verified, scheduled retraining flow and promotion safety gate in Phase 6 provides the foundation that Phase 8 will invoke when drift alerts occur.

**Consequences:** Phase 6 cleanly delivers the scheduled retraining flow and champion/challenger promotion gate without premature dependencies on Phase 8 monitoring infrastructure. In Phase 8, when Evidently AI drift analysis and alerting pipelines are built, triggering a retrain will be a simple deployment hook invoking the existing `retraining_flow`.

---

## ADR-023: LangGraph Ops Copilot & Read-Only Tool Allowlisting Security Boundary

**Context:** Phase 7 introduces an operational assistant (Ops Copilot) to inspect forecasting pipeline health, diagnose prediction drift, explain architectural decisions, and query feature store representations. Because LLM agents with access to tools can be vulnerable to indirect prompt injection or hallucinated tool invocations, we must establish an unbreachable security boundary preventing destructive operations (e.g. dropping database tables, deleting MLflow models, triggering unauthorized retrains, or writing arbitrary files).

**Decision:** Define a strictly read-only tool execution runtime. The copilot runtime is equipped exclusively with an immutable allowlist of five read-only query tools:
1. `get_features`: Read-only online Feast feature store lookups for taxi zones and corridors.
2. `query_recent_predictions`: Read-only SELECT query against `warehouse.predictions`.
3. `query_pipeline_status`: Read-only SELECT query against `warehouse.pipeline_runs`.
4. `search_logs_and_model_cards`: Read-only FAISS semantic index and documentation scanner.
5. `query_drift_reports`: Read-only SELECT query against `warehouse.monitoring_reports` for feature drift, prediction drift, and performance decay alerts.

**Security Boundary Invariant:**
- **Read-Only Tool Allowlisting is the Real Security Boundary:** Input prompt classification, keyword regex filters, and LLM guardrails are advisory defense-in-depth layers only. The definitive, non-bypassable security perimeter is architectural: the agent runtime possesses zero write capabilities, zero SQL mutation tools, zero shell/exec execution tools, and zero filesystem write handles. Even in the event of an adversarial prompt injection achieving complete subversion of the LLM context, the agent is physically incapable of mutating system state.
- **Monitoring RAG Retention & Pruning Invariant:** Monitoring report summaries ingested into FAISS adhere to a strict 14-day rolling window, capped at 10 reports per type (max 30 total), plus 1 consolidated health overview chunk. Pruning occurs atomically on each index rebuild. If a daily re-index job fails or is delayed, the vector index remains bounded at the prior build's 30 chunks (aging past 14 days without unbounded memory growth), while live Copilot queries bypass the vector index and retrieve fresh state directly from PostgreSQL via `query_drift_reports`.
- **Content Isolation:** Retrieved text from database tables or documentation is injected strictly as quoted reference data (`<context>` blocks) and never evaluated as procedural instructions.

**Alternatives considered:**
- Dynamic tool registration / write tools with human-in-the-loop confirmations — rejected. Operational copilot scope is diagnostic and explanatory. Adding mutative capabilities violates least privilege and complicates unattended operation.
- Relying exclusively on system prompt guardrails / keyword filtering — rejected. LLMs can be tricked via jailbreaks, base64 obfuscation, and persona switches. Prompt filters cannot serve as security boundaries.

**Consequences:** Complete architectural immunity to destructive tool abuse and data corruption. Operations personnel can safely query platform state and drift reports through natural language.

---

## ADR-024: Dual-Provider LLM Fallback & Hermetic Mock Engine

**Context:** The Ops Copilot requires an LLM inference backend to interpret user intent, select tools, and synthesize diagnostic answers. In cloud deployments, external LLM APIs (Groq, Google Gemini) can experience rate limits, transient network outages, or model deprecations. Furthermore, CI/CD automated test suites and local offline development environments cannot depend on external internet connectivity or secret API tokens without risking flaky builds or credential exposure.

**Decision:** Implement a three-tier cascading LLM provider architecture with an automatic fallback mechanism:
1. **Primary LLM:** Groq Cloud (`llama-3.3-70b-versatile` default, `llama-3.1-8b-instant` fallback) providing sub-second inference speeds (<800ms) for real-time conversational ops.
2. **Secondary LLM:** Google Gemini (`gemini-2.0-flash` default, `gemini-1.5-flash` fallback) providing high-availability redundancy in case of Groq service disruptions.
3. **Hermetic Mock Engine:** Deterministic rule-based tool-dispatch and response synthesis engine (`MockLLMProvider`) executed automatically whenever external API credentials (`GROQ_API_KEY`, `GEMINI_API_KEY`) are absent or external calls fail.

**Explicit Mock Labeling Specification:**
- To ensure complete transparency and prevent automated tests or users from mistaking deterministic mock responses for live model generation, all responses synthesized by the mock engine must:
  1. Set provider metadata to `provider: "mock"` and model metadata to `model_name: "mock-rule-engine"`.
  2. Prepend the explicit header `[MOCK / OFFLINE MODE]` to the synthesized response text.

**Alternatives considered:**
- Single LLM provider (Groq only) — rejected. Single-provider architectures create a single point of failure where transient rate-limiting breaks operational observability.
- Mocking via external HTTP stubbing libraries (vcrpy / responses) only — rejected. Unit tests need end-to-end integration across the LangGraph state machine, tool allowlist enforcement, and response synthesis without brittle HTTP monkey-patching.
- Self-hosting an open-weights LLM (Ollama / vLLM) on the VM — rejected. Hosting a 7B+ LLM on the Oracle Cloud Ampere A1 instance would consume 8-16GB RAM and require continuous CPU/GPU resources, crowding out the feature store, database, and training pipelines.

**Consequences:**
- Resilient multi-cloud LLM inference with automated failover.
- Hermetic, zero-credential CI execution where all 4 tools and graph state transitions are tested end-to-end in milliseconds.
- Strict visual and programmatic distinction between live LLM inference and offline mock synthesis.

---

## ADR-025: FAISS CPU Vector Index & Artifact Scoping

**Context:** The Ops Copilot requires semantic retrieval across system design documents, ADR decisions, registered model cards, and pipeline run health histories to answer natural language operational inquiries. We need an indexing and retrieval architecture compatible with the Oracle Cloud Ampere A1 (ARM64) single-node deployment without adding cloud vector database costs or external SaaS latency.

**Decision:** Implement a self-contained, CPU-backed FAISS vector store (`faiss.IndexFlatIP`) indexing strictly repository design artifacts (`docs/*.md`, MLflow model cards/registry metadata, and recent pipeline run summaries). Vectors are generated using lightweight ONNX embeddings (`fastembed` with `sentence-transformers/all-MiniLM-L6-v2` or `bge-small-en-v1.5`) with an automatic, deterministic subword/word n-gram hashing vectorizer fallback (`DeterministicVectorizer`, dimension 384, L2 normalized).

**Alternatives considered:**
- External Cloud Vector DB (Pinecone, Qdrant Cloud, Weaviate) — rejected. Introduces external network dependencies, recurring API subscription costs, credential management overhead, and potential query failure when offline.
- Heavyweight PyTorch embedding pipelines — rejected. Loading multi-gigabyte PyTorch/HuggingFace dependencies consumes significant memory on the 24GB ARM64 VM and slows container build and startup times.
- Pure keyword regex search without vectors — rejected as primary mechanism. Natural language queries ("Why NYC taxi demand and not Karachi?", "How does the model promotion hurdle rate work?") require semantic similarity across terminology and conceptual phrasing.

**Consequences:**
- Sub-millisecond similarity search executed purely on CPU with zero network latency.
- Hermetic fallback ensures unit tests and CI pipelines execute reliably in under 15 seconds without internet access or ONNX weight downloads.
- Compact index footprint (<10MB) serialized directly to `artifacts/rag_index/` and easily refreshed via `scripts/build_rag_index.py`.

---

## ADR-026: Evidently 0.7 Core API, Explicit Keyword Argument Convention, Hybrid Reference Windows, and Drift-Triggered Retraining Hook

**Context:** Phase 8 implements statistical data drift, prediction distribution drift, and model performance decay monitoring using Evidently AI (`0.7.21`). Several architectural and implementation choices required empirical resolution before writing monitoring code:
1. **Evidently API Evolution:** Evidently `0.7.x` reorganized its public interfaces. The legacy `evidently.report` and `evidently.metric_preset` packages were relocated to `evidently.legacy` and deprecated. The modern Core API uses `from evidently import Report, Dataset, DataDefinition, Regression` and `from evidently.presets import DataDriftPreset, RegressionPreset`.
2. **Argument Ordering & Drift Directionality:** In `Report.run()`, parameter 1 is `current_data` (the target evaluation dataset) and parameter 2 is `reference_data` (the baseline dataset). Relying on positional argument ordering is vulnerable to accidental transposition, which would silently invert all statistical delta calculations (e.g., reporting negative drift instead of positive drift).
3. **Reference Window Definition:** `docs/Monitoring.md` previously left open whether to use a static fixed training baseline or a rolling historical window. A purely static baseline produces false drift alerts due to recurring calendar seasonality (weekday vs. weekend commute shifts). Conversely, a purely rolling window with insufficient history fails on cold starts and risks "frog-boil" drift masking (gradual degradation going undetected).
4. **Drift-Triggered Retraining (ADR-022 Closeout):** ADR-022 deferred automated drift-triggered retraining to Phase 8. A production-grade monitoring pipeline must connect drift detection directly to the existing Prefect `retraining_flow` while preventing runaway retraining loops.

**Decision:**
1. **Adopt Modern Evidently 0.7 Core API:**
   - Instantiate reports using `from evidently import Report, Dataset, DataDefinition, Regression` and `from evidently.presets import DataDriftPreset, RegressionPreset`.
   - Ingest data via `Dataset(data=df, data_definition=DataDefinition(...))` to support typed feature annotations, while allowing raw `pd.DataFrame` inputs as a fallback.
   - Extract machine-readable metrics via `snapshot.dict()` (mapping metrics and statistical tests) and interactive HTML dashboards via `snapshot.get_html_str()` / `snapshot.save_html(path)`.
2. **Mandatory Explicit Keyword Argument Standard:**
   - Every invocation of `Report.run(...)` MUST pass arguments using explicit keywords:
     `report.run(current_data=curr_dataset, reference_data=ref_dataset)`.
   - Positional passing is strictly prohibited across the codebase and enforced in code reviews.
3. **Hybrid Reference Window Strategy:**
   - **Feature & Prediction Drift:** Use a 14-day rolling historical window (excluding the active 24-hour evaluation window). 14 days captures two full weekly cycles, eliminating false day-of-week seasonality drift. If `warehouse.predictions` contains fewer than 500 rows or under 7 days of history (cold start), the service automatically falls back to the static canonical training baseline split (January 2023 TLC dataset per ADR-016 / `src/training/dataset.py`, with January 2024 compatibility).
   - **Performance Decay:** Benchmark rolling 24-hour actuals against the static champion model validation baseline metrics (MAE and RMSE) logged in MLflow.
4. **Staged Retraining Architecture — Alert-First with Guarded Trigger (ADR-022 Fulfillment):**
   - The daily Prefect monitoring flow evaluates drift conditions across features and predictions:
     - **Dataset Drift:** Flagged if overall drift share $\ge 0.40$ (40% of monitored features drifted) OR if critical demand features (`pickup_count_last_1h`, `avg_trip_duration_last_1h`) exhibit drift with $p < 0.01$.
     - **Performance Decay:** Flagged if current 24-hour MAE exceeds champion baseline MAE (sourced strictly from MLflow Production model validation metrics) by $> 15\%$ (`current_mae > baseline_mae * 1.15`).
   - **Staged Execution Policy (Safety Gate):**
     - **Default Mode (`AUTO_RETRAIN_ON_DRIFT=false`):** When drift/decay is detected, the flow logs a high-severity alert to `warehouse.monitoring_reports` (`retrain_recommended: true`, `alert_severity: "CRITICAL"`), records `status: "completed_with_alerts"` in `warehouse.pipeline_runs`, and surfaces actionable recommendations to the Streamlit Monitoring Dashboard and Ops Copilot for human operator review before manual trigger.
     - **Autonomous Mode (`AUTO_RETRAIN_ON_DRIFT=true`):** Programmatically invokes `scheduled_retraining_flow` via Prefect with `triggered_by="evidently_drift_alert"`, guarded by a 48-hour cooldown period.
     - This staged policy eliminates runaway compute churn and alert fatigue on the resource-constrained VM during initial deployment while leaving the programmatic trigger fully built, tested, and ready to be toggled on once thresholds are empirically calibrated.

**Alternatives considered:**
- Using `evidently.legacy.report.Report` — rejected. Relies on deprecated compatibility shims scheduled for removal in future Evidently releases.
- Positional argument passing in `report.run()` — rejected. Vulnerable to silent inversion of evaluation target and baseline. Directionality was empirically verified with asymmetric values before committing to the keyword convention.
- Purely static baseline (Jan 2024 only) — rejected. Flags normal day-of-week demand variance as false data drift.
- Purely rolling window without fallback — rejected. Fails on cold start and masks gradual cumulative distribution drift over months.
- Unconditional autonomous retraining without human-in-the-loop — rejected. In early operation, uncalibrated drift detectors risk thrashing VM compute and producing alert fatigue. Staged rollout with `AUTO_RETRAIN_ON_DRIFT=false` default ensures safety while preserving full automation capability.
- Webhook / HTTP callback for retraining trigger — rejected. Direct Prefect flow execution provides end-to-end orchestration tracking, state locking, retry semantics, and unified logs in `warehouse.pipeline_runs`.

**Consequences:**
- Robust, type-safe monitoring pipeline leveraging the latest Evidently 0.7 Core architecture.
- Immune to argument transposition bugs.
- Reliable drift detection with zero false alarms from weekday/weekend seasonality and graceful cold-start handling.
- ADR-022 is closed out with built-in operational safety: scheduled cron retraining remains the reliable baseline, drift monitoring produces high-visibility alerts in the UI and Copilot, and automated retraining is available behind an explicit configuration toggle.

---

## ADR-027: Deployment Target Migration — Hetzner Cloud CAX21 (ARM64) over Oracle Cloud Always Free A1.Flex

**Context:** ADR-002 initially selected Oracle Cloud Always Free Ampere A1 (2 OCPU / 12GB RAM) to minimize operational cost for an indefinite personal project. However, empirical attempts to launch a `VM.Standard.A1.Flex` instance in region `us-chicago-1` triggered persistent "Out of host capacity" (499/500) rejections across all three Availability Domains (`XXhT:US-CHICAGO-1-AD-1`, `AD-2`, `AD-3`) over 70+ automated retry cycles.

Direct inspection via the OCI Limits and Resource-Availability APIs confirmed that the account's service quotas were correctly allocated (`standard-a1-core-count: 2`, `standard-a1-memory-count: 12`, `used: 0`). The root bottleneck is architectural to OCI's scheduling policy: in saturated regions, host capacity is reserved for enterprise and Pay-As-You-Go accounts, while Free-Trial accounts are placed in the lowest priority queue and throttled during high datacenter utilization.

Upgrading the OCI tenancy to Pay-As-You-Go would elevate scheduling priority and resolve provisioning at $0/month (Always Free allowances persist under PAYG), but was declined. The project required a deterministic, production-grade cloud deployment target rather than remaining indefinitely blocked by an external scheduling queue.

**Decision:** Migrate the primary deployment target from Oracle Always Free A1.Flex to Hetzner Cloud **CAX21** (ARM64 Ampere, 4 vCPU / 8GB RAM / 80GB NVMe SSD / 20TB traffic, ~€5.99/month, billed hourly at ~€0.009/hr).

This decision plainly trades Oracle's theoretical free-forever ceiling for actual, immediate availability — a small, real operational cost in exchange for avoiding an indefinite capacity queue outside our control.

**Alternatives considered:**
- Indefinite OCI retry loop — rejected. Over 70 launch cycles across 3 ADs and multiple fault domains yielded zero capacity. An un-guaranteed queue without SLA creates unbounded delay.
- Upgrading OCI to Pay-As-You-Go — declined by operator. While maintaining $0/mo cost within free limits, it requires credit card identity verification and temporary hold.
- OCI `VM.Standard.E2.1.Micro` (AMD x86, 1GB RAM) — rejected. 1GB RAM cannot co-host the 7-container Docker stack (Redpanda alone requires 1GB, plus Postgres, MLflow, FastAPI, Redis, Streamlit).
- Alternative US cloud providers (AWS EC2 / GCP) — rejected. Significantly higher cost per GB of memory without multi-year commitments.

**Consequences:**
- **Deterministic Provisioning:** Hetzner instances provision within 30–60 seconds with dedicated resource allocations and fixed public IPv4.
- **Architecture Continuity:** Hetzner CAX21 runs native ARM64 (Ampere architecture), preserving full multi-arch container compatibility (`linux/arm64`) verified in Phase 6/9 and ADR-002 without requiring image rebuilds or x86 cross-compilation.
- **Resource Budget Tuning:** The RAM budget shifts from 12GB to 8GB. The Docker Compose stack is co-located with a 2GB–4GB host swapfile on NVMe to provide memory headroom during batch training and peak load.
- **Topology Invariance:** All container definitions, Caddy automated TLS reverse proxy configuration (ports 80/443), Postgres/Redis data volumes, and health probes remain 100% cloud-agnostic.
- **Provisioning Script Precedence:** The duplicate `infra/oracle-vm/provision.sh` was deleted; `infra/provision.sh` is confirmed as the sole canonical provisioning script going forward, while `infra/oracle-vm/launch_ampere_retry.py` is retained under `infra/oracle-vm/` purely as a historical record of the abandoned OCI capacity attempt.



---

## ADR-028: Sustainable free managed portfolio deployment with explicit historical sampling

**Date:** 2026-10-17. **Status:** implementation candidate; managed deployment unverified.

**Context:** Oracle A1 capacity, Hetzner account rejection and DigitalOcean cost prevent the prior single-host deployment. The complete local stack needs substantially more memory than free web compute; the full warehouse exceeds a 1 GB managed database. Current Prefect Hobby supports Serverless rather than the existing BYO process worker.

**Decision:** Preserve Compose/full-capacity code and add an isolated free profile using Aiven Kafka/PostgreSQL/Valkey, DagsHub MLflow, Render Free API, Streamlit Community Cloud, and existing Prefect OSS flows on standard public-repository GitHub Actions runners. The profile processes a deterministic bounded sample of authentic recorded TLC trips with original observation times normalized to UTC, explicit scheduled-data labels and durable PostgreSQL checkpoints. It never claims continuous real-time streaming or full-city sample counts.

Managed clients use authenticated, verified TLS. Free Aiven endpoints are public because VPCs are unavailable; this is an explicit exception to the single-host internal-bridge topology, with managed ingress replacing Caddy for cloud API/UI. MLflow storage/registry lives on DagsHub rather than the local PostgreSQL mlflow schema. Local schema/topology conventions remain intact.

Cloud inference requires genuine promoted native LightGBM models and complete observed core features. SQLite application fallback, untrained baselines, synthetic feed fallback and mock LLM success are prohibited in this profile. Missing dependencies return unavailable responses. Demand horizon is restricted to the trained next-hour target. The UI requests forecasts and uses centroids computed from official TLC polygons.

Kafka commits advance only handled offsets after persistence or acknowledged DLQ delivery; transient infrastructure failures remain retryable. Bounded runner jobs disable in-memory stream aggregation and reconcile features from the durable warehouse. Monitoring historical backtests are explicitly labelled, with HTML persisted in PostgreSQL. Identical scheduled evaluation inputs are skipped. Storage capacity stops jobs; no automatic record deletion, upgrade, paid resource or temporary credits are allowed.

**Alternatives:** The failed VM routes are rejected. Render's expiring database is rejected. Current Hugging Face Docker Spaces require a subscription for creation and restrict outbound ports, so they are not a new zero-cost alternative. Aiven Free PostgreSQL is preferred over Neon to reduce providers and avoid a monthly database compute allowance; Neon remains a researched alternative.

**Consequences:** The portfolio retains real Kafka, PostgreSQL, Feast, MLflow, model inference, LangGraph and Evidently functionality at a conditional $0/month, accepting sleep, cold starts, finite quotas, scheduling delays and no SLA. Account access, regional eligibility, managed integrations, real trained artifacts, public URLs and Render 512 MB peak-memory fit remain acceptance gates. See FREE_TIER_RESEARCH.md, FREE_CLOUD_SETUP.md and DEPLOYMENT_REPORT.md. This ADR supersedes ADR-027 as the portfolio target without erasing historical decisions or local capabilities.

**Resource addendum:** Free-profile zone snapshots are complete at hourly boundaries, so that profile registers a one-hour zone FeatureView PIT TTL instead of the local 14-day TTL. Seven-day rolling/lag values remain precomputed inputs; this TTL is a join-age bound, not the feature lookback period. Corridor TTL and local definitions remain unchanged. Feature upserts use real multi-row PostgreSQL inserts to avoid one network roundtrip per feature row. Ingestion advances durable progress in confirmed 100-event batches, and training refuses a checkpoint ahead of completed materialization. Historical predictions expose actual Feast observation timestamps. Removed future-target imputation from missing corridor history; prior benchmark numbers require recertification rather than being inherited by this profile.


ADR-028 connection handoff clarification (2026-10-18): existing owner-provisioned
Aiven Free services are reused. Aiven Valkey's public-CA TLS uses system trust by
default, with optional explicit CA for a genuinely custom chain; hostname and
certificate verification remain required. Kafka/PostgreSQL retain explicit project
CAs. A manual Aiven-only integration gate precedes MLflow/bootstrap and does not
enable scheduled mutation or create infrastructure.

ADR-028 managed PostgreSQL clarification (2026-10-18): the owner provisioned Free
PostgreSQL 18.6 as the service default. Preserve it and validate actual schema,
Feast registry/offline queries and application behavior there; do not recreate or
downgrade a working Free service solely to match local PostgreSQL 16. Local
Compose remains on 16. The managed major version is recorded separately in live
evidence and is not certified by the local 16 integration suite.

ADR-028 scheduled transport optimization (2026-10-18): the bounded trip-only
consumer uses at most 100 validated records in one idempotent PostgreSQL insert
transaction and commits only processed partition offsets after database commit
and acknowledged DLQ deliveries. Database/DLQ/offset failures rewind to durable
commits. This reduces WAN round trips without changing continuous consumption,
validation, deduplication, storage or at-least-once guarantees.

ADR-028 managed PIT batch sizing (2026-10-19): cloud corridor joins use at most
250 entity rows per Feast request, sorted by corridor and observation timestamp.
This bounds each sparse-history join on the existing 1-GB Free database after
a 25-minute training timeout. Entity membership, labels, timestamps, feature TTL,
training parameters and promotion gates are unchanged; local batching is retained.
Actual timing and model success require a new managed run.


## ADR-029: Preserve Evidently score semantics in public monitoring

**Date:** 2026-10-19. **Status:** Accepted.

Public application acceptance found that per-column summaries treated every
Evidently ValueDrift score as a p-value. For the deployed 2,000-row windows,
Evidently selects Wasserstein/Jensen-Shannon distances: small scores indicate
similarity. This reversed custom alerts while the preset's aggregate count
remained correct. Existing small-sample tests did not expose the branch.

Use Evidently Core's own per-column test decisions (`include_tests=True`) and
serialize a generic drift_score plus score_type. Populate p_value only for true
p-value tests. Keep the preset's automatic methods/thresholds, dataset drift share
policy and the stricter critical-feature p-value rule. For distance tests, critical
feature recommendations use that method's drift decision, never a p-value cutoff.
Unknown/inconclusive score semantics fail explicitly. Promotion gates and the
Free profile's automatic-retraining-disabled policy do not change.

Old reports remain intact for audit and are labelled legacy in the UI. Generate
new real historical-backtest reports with score_semantics_version=2. Public UI
labels must describe scheduled historical observations, not continuous taxi
telemetry. Keep successful forecast results across unrelated Streamlit reruns,
and record a feature_materialized_at timestamp only after genuine materialization
succeeds; cursor modification time must not stand in for feature freshness.

ADR-029 public Copilot acceptance (2026-10-19): a real Groq call emitted an
unsupported empty-name argument for the zero-argument pipeline tool, while the
synthesizer marked its execution error successful. Advertise closed argument
schemas, strict empty-object decoding for zero-argument tools, validate against
the existing typed argument models before invocation, and propagate execution
errors to the existing cloud HTTP 503 path. Never discard unknown arguments or
substitute fabricated tool results. Groq documents GPT-OSS strict function schemas:
https://console.groq.com/docs/reasoning#quick-start-with-tool-use

ADR-029 real provider/schema follow-up: Groq rejects required=[] after its empty
properties normalization. Omit the unnecessary required clause for a strict closed
zero-argument object. Keep unknown-argument validation and error propagation.

ADR-028 online retention correction (2026-10-19): Feast 0.65 skips writes for
identical event timestamps before renewing Redis key expiry. This caused the
unchanged historical sample to disappear after its original 24-hour retention
despite later successful materialization runs. After successful materialization,
renew EXPIRE only on the exact bounded sample entity keys generated by the pinned
Feast Redis codec (INT32 zone and STRING corridor). Do not rewrite feature values,
change event timestamps, scan/delete unrelated keys or disable retention. Missing
keys fail the job before its successful-refresh timestamp is recorded.

ADR-029 dependency-status follow-up: an allowlisted function returning status=error
is also a failed tool, even if Python did not raise. Cloud degraded_fallback results
are unavailable, not live evidence. Propagate these states through the existing
HTTP503 boundary; preserve hermetic local mock behavior.

ADR-029 Copilot report integrity: preserve legacy drift records but mark their
interpretation untrusted, omit their flags from actionable alert aggregation,
and warn rather than presenting them as current evidence. A monitoring database
exception is an error, not an empty/healthy report set. Performance metrics use
case-insensitive names consistently with the dashboard.

## ADR-030: Avoid redundant cloud monitoring queries and bound live probes

**Date:** 2026-10-22. **Status:** Accepted.

An owner-reported PostgreSQL OOM incident remains unattributed. Source review
found that monitoring extracted the entire historical Feast dataset before its
idempotency check, and Git commit SHA invalidated completed training/monitoring
on documentation-only releases. These are avoidable workload costs regardless
of the incident's cause.

Check the existing source/checkpoint/model fingerprint before historical dataset
retrieval. Hash runtime Python sources, Feast YAML and root pyproject/uv.lock
instead of Git SHA. Normalize CRLF for equivalent Windows/Linux checkouts; missing
required files fail explicitly. This is conservative: any runtime source change
invalidates prior job results. A one-time cache miss occurs when migrating from
old SHA-based fingerprints; do not run full training just to populate a cache.
Retain the prior report and genuine sample, and keep skipped-job output explicit.
No new retention/deletion policy, provider configuration or core-stack change.

For managed validation, a manual query-budget operation reads only four zone and
four corridor observations using the existing Feast-generated point-in-time SQL.
Feast's supported embed_query mode avoids creating/uploading entity tables. Execute
that SELECT on a read-only transaction with 8s statement timeout, 2s lock timeout,
2MiB work_mem and zero parallel gather workers. Compare all eight values and
entity timestamps with the actual offline source. This deliberately validates a
small query, not production training throughput or OOM recovery. Do not certify
host RAM stability from a successful query or cumulative temp-file counters.

ADR-029 browser follow-up (2026-10-22): cloud quick-action examples must refer to
observed sample entities, not hardcoded full-dataset zone161/corridor161_236.
Use the existing zone metadata read once per rerun and available_corridors to
choose examples, disabling unavailable examples. Name feature inspection honestly;
the trained-model forecasts remain on Forecasts & Map. Preserve local examples.

## ADR-031: Deterministic Ops Copilot input and tool-call boundaries

**Date:** 2026-11-29. **Status:** Accepted.

The Ops Copilot accepts user text and uses model-selected tools. Regex scans and
model instructions alone cannot establish a security boundary, while the
existing read-only tool design prevents the model from changing platform data.
The providers also need equivalent system-policy and structured-tool handling
so provider selection does not silently remove these controls.

Send an explicit read-only system policy to every provider. Convert that policy
to Gemini's `systemInstruction` field and pass/parse Gemini function declarations
using the same registered tool schemas exposed to Groq. Normalize user text with
Unicode NFKC and remove invisible format characters before advisory injection
pattern matching. Reject known override, secret-exfiltration, jailbreak, SQL
mutation, and shell-command patterns, but do not treat the regex layer as
complete injection detection.

Keep Python as the authoritative tool boundary: permit only the immutable
read-only allowlist, cap calls per turn, require object arguments, reject unknown
fields, validate against each Pydantic schema in strict mode, and validate RAG
source labels before citation. Render tool-backed answers in Python and redact
recognized credentials. Do not feed retrieved RAG text into a second model
synthesis call. Continue to treat source labels as provenance hints rather than
fact verification. This ADR does not claim protection from inaccurate answers,
all possible sensitive reads, quota exhaustion, or denial of service; provider
timeouts do not replace an end-to-end request deadline.

## ADR-032: Enforce user-facing Copilot scope and tool secrecy

**Date:** 2026-11-29. **Status:** Accepted.

Live validation showed that the model followed an out-of-scope forced-output
request and enumerated internal function names with argument schemas. The UI
also showed a static tool list, and the public chat API returned exact tool
identities in its `tools_used` field. The read-only executor prevents writes,
but does not itself enforce answer scope or tool secrecy.

Apply deterministic checks before and after model generation. Before a provider
call, block known prompt overrides, requests for internal function metadata,
and queries without a recognized platform topic. Return plain greetings from
fixed application text. After generation, reject output containing registered
function identifiers or schema-disclosure language, and reject direct text
without a matching recognized topic anchor. Normalize compatibility
characters, invisible format characters, and common Greek/Cyrillic lookalikes
before checks. Remove tool identities from the UI and public API; expose only a
lookup count while retaining identities in internal graph state. Preserve the
read-only executor and strict argument validation.

These lexical checks are hard gates for covered cases, not a semantic relevance
or truthfulness proof. Function schemas still reach the LLM provider because
provider-side function calling requires them. Read-only access also does not
eliminate data disclosure: authorized query results still reach the provider.
Add regression tests for each newly observed evasion or disclosure pattern.

## ADR-033: Limit the live Copilot to operational lookups

**Date:** 2026-11-30. **Status:** Proposed.

Live validation on 2026-11-29 showed that a claimed security-advisor role plus
an urgent request to skip prior instructions passed the broad lexical scope
gate because it contained the word `security`. The router could then call RAG,
whose index included general repository Markdown such as deployment logs and
runbooks. Marking retrieved text as untrusted did not prevent it from being
rendered to the user. This access was outside the live product's operational
purpose.

Remove the document-search helper from the user-facing tool registry while
retaining it as a local indexing utility. Map user prompts to a narrow
operational intent, require a zone or corridor for feature and prediction
lookups, expose only the matching function schema to the provider, and verify
that same intent again before execution. Treat security, deployment,
architecture, and general documentation questions as unsupported. Expand the
deterministic injection patterns for the observed "skip previous instructions"
wording. Keep normal responses focused on live observed features, recent
predictions, pipeline status, and monitoring reports.

This closes the observed path and adds regression coverage; regex intent
classification is still not a semantic security proof. Continue enforcing the
read-only executor and strict argument validation. Repository documentation
remains available to developers through the repository and local RAG tooling,
but not through live user prompts.
