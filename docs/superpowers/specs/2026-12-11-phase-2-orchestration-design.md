# Phase 2 — Orchestration & Alerting: Design

Date: 2026-12-11 · Status: approved; builder check done, questions resolved
Roadmap source: `PROJECT_BLUEPRINT.md` §7 Phase 2.

## Intent

Phase 1 delivered the pieces separately. A GitHub Actions cron ingests YouTube into the GCS
lake, and someone runs `dbt build` by hand. Nothing connects the two, and nothing reports a
failure. Phase 2 joins them into one scheduled pipeline that gates bad data and sends alerts,
all running locally under Dagster.

**Milestone:** the Dagster lineage graph (source → Bronze → dbt models → publish → alerts)
running daily on a schedule on the dev machine, started with `docker compose up`.

This is a resume project. The pipeline must be explainable end to end, so lineage
visibility matters as much as automation.

## Goals

- Daily-partitioned Dagster assets for YouTube ingestion (channels, videos, comments).
- dbt models as individual Dagster assets, so the graph shows each model.
- A publish step that copies `warehouse.duckdb` to `serving.duckdb` only when `dbt build`
  passed (D6: copy, then atomic rename).
- A daily schedule plus retries with backoff on ingestion.
- Discord alerts: (a) run failures, (b) viral spikes.
- Docker Compose running Dagster webserver + daemon + Postgres locally.

## Non-goals

- App container, Caddy, Streamlit (Phase 3).
- GCP VM, reading the GCS lake from Dagster/dbt, retiring `bootstrap-ingest.yml` (Phase 4).
- AI enrichment and pgvector tables (Phase 3). Postgres ships now, but only for Dagster storage.
- Weekly AI digest (Phase 3 stretch).

## Anti-goals

- Touching the GCS bootstrap history or the `bootstrap-ingest.yml` cron. It must keep
  collecting real history unchanged until Phase 4.
- Overwriting a good `serving.duckdb` with a build whose tests failed.
- Alerts that need a secret to run tests or CI: Discord must be optional.
- Spamming Discord: one alert per video per day, and reruns must not re-alert.

## Constraints

- YouTube quota: 10k units/day, shared between the bootstrap cron and local Dagster (same key
  or a second key). One run is far below this, but retries must not loop without a limit.
- Source APIs return current values only. Ingesting a past partition would label today's
  numbers with an old date. `run.py` already rejects non-today dates unless
  `--allow-past-date` is given, and the Dagster ingestion asset must keep that guard.
- Dev machine is Windows, the container is Linux: `pathlib`, no shell assumptions.
- New dependencies must be logged in `PROJECT_BLUEPRINT.md` §0 (AGENTS.md hard rule).
- Unit tests make no real API or Discord calls (recorded fixtures / fakes).

## Approaches considered (what local Dagster runs against)

| | Approach | Trade-off |
|---|---|---|
| **A (chosen)** | Dagster ingests into its own local lake (`data/lake`) | Simple and isolated, mirrors the Phase 4 VM setup. Uses a second daily ingest's worth of quota, and local history starts empty, so spike alerts are tested on the sample lake until history builds up. |
| B | Dagster skips ingestion and transforms the GCS lake | Real history at once, but needs DuckDB GCS auth now, and the graph doesn't start at the source. |

The human picked A. GCS reading moves to the Phase 4 migration.

## Decisions (stated by Claude, accepted with the breakdown)

- **D17 (new): `dagster` + `dagster-dbt` (+ `dagster-postgres` for Compose).** `dagster-dbt`
  loads the dbt manifest so each model is its own asset. A plain `dbt build` subprocess would
  show one opaque box instead.
- **Dagster storage:** default SQLite under `DAGSTER_HOME` for `dagster dev`, Postgres
  (`pgvector/pgvector:pg16` image, ready for Phase 3) under Compose.
- **Schedule:** daily at 08:00 UTC (blueprint §4). It doesn't clash with the bootstrap cron
  (00:17 UTC, different lake).
- **Discord:** one module, `socialpulse/orchestration/discord.py` (webhook POST via `httpx`,
  already a project dependency).
  `DISCORD_WEBHOOK_URL` is an optional `SecretStr` in `config.py`. When unset, alerts are
  logged, not sent.
- **Partitioning:** ingestion assets use a `DailyPartitionsDefinition` that starts on the
  history start date. dbt assets are **unpartitioned**: dbt rebuilds the warehouse from
  every Bronze partition, so a run after today's ingestion rebuilds everything.
- **Viral spike rule: age-matched (human's choice, option A).** The blueprint's plain
  "≥ 3× the channel's trailing median" would flag every new upload, because new videos
  always out-gain old ones. Instead, compare videos *at the same age*. For video *v* on day
  *d*, with age *k* = `snapshot_date − published_at::date` in days (k ≥ 1, so `views_delta`
  exists), the baseline is the median `views_delta` of the **same channel's other videos at
  age k**, taken from snapshots in the 90 days before *d*. *v* is spiking when
  `views_delta ≥ 3 × baseline`, with **at least 3** comparable videos, and `is_live` rows
  are excluded. The multiplier, window and minimum count are dbt vars. Expected behaviour:
  quiet for the first few weeks of local history (big creators upload about weekly), then
  meaningful. Options considered: B (ignore videos younger than 3 days) misses viral new
  uploads; C (the plain blueprint rule) alerts on every upload.
- **Ingestion failures (Claude's call):** if any source or creator fails, the ingestion
  asset fails after writing nothing incomplete for that day, so dbt and publish don't run.
  `serving.duckdb` keeps the last good copy and the failure alert fires. A partial day must
  never reach gold, because missing rows would distort deltas and cause false spikes.
- **Quota and retries (Claude's call):** the same `YOUTUBE_API_KEY` as the bootstrap cron
  (no new variable). `RetryPolicy(max_retries=2)` with exponential backoff, and a
  quota-exceeded error (HTTP 403 `quotaExceeded`) fails at once without retrying.
- **What `serving.duckdb` holds (Claude's call, refines D6):** only the gold mart tables
  (`dim_*`, `fct_*`), materialised as real tables. Build: write a temp DuckDB file next to
  the target (`ATTACH` the warehouse read-only, `CREATE TABLE … AS SELECT` each mart), then
  `os.replace` it onto the target. A plain file copy would carry the staging views, whose
  relative `read_parquet('./data/lake/…')` paths break in the app container. Update D6 to say so.
- **Partition start (Claude's call):** `DAGSTER_PARTITIONS_START` setting, defaulting to the
  date of the first local run. It is separate from D10's GCS history start (2026-12-06),
  because past partitions can never be filled (today-only guard), and the UI shouldn't show
  permanently missing days.

## Issue breakdown

Plan numbers continue from Phase 1 (last was plan(9)). Milestone:
`Phase 2 - Orchestration & Alerting`.

### plan(10) — Dagster skeleton with partitioned ingestion and dbt assets (`type:feature`)
- Add `dagster`, `dagster-webserver`, `dagster-dbt` and log D17.
- `orchestration/definitions.py` exposing `defs`. The AGENTS.md command
  `dagster dev -m socialpulse.orchestration.definitions` must work.
- A multi-asset producing `bronze/youtube/{channels,videos,comments}` for a daily
  partition. It reuses `youtube_extract` + `write_partition` (no CLI subprocess). It refuses
  a partition that isn't today (UTC), the same rule as `run.py`. Asset metadata records row
  counts and quota units.
- dbt assets via `@dbt_assets`, with each staging source mapped to the Bronze asset keys so
  the graph links them.
- `RetryPolicy(max_retries=2)` with exponential backoff; `quotaExceeded` fails at once; any
  source/creator failure fails the asset (no partial day).
- `DAGSTER_PARTITIONS_START` setting.
- Tests: definitions load; the ingestion asset with a fake client writes the expected
  partition; the non-today partition is rejected.

### plan(11) — dbt gate, `serving.duckdb` publish, daily schedule (`type:feature`)
Depends on plan(10).
- A `serving_duckdb` asset downstream of every dbt mart asset. It builds a temp DuckDB file
  containing only the gold marts as tables, then uses `os.replace` onto the target (atomic
  on both OSes). It runs only when all upstream dbt assets materialised and their tests
  passed. Update D6 in the blueprint to say "marts only".
- `SERVING_DUCKDB_PATH` setting (default `data/serving.duckdb`).
- A daily job (ingest → dbt → publish) + `ScheduleDefinition` at 08:00 UTC.
- Tests: the publish is atomic (the target is never half-written); the publish is skipped
  when a dbt test fails (sample lake with a deliberately bad row, or a mocked dbt result).

### plan(12) — Discord failure alerts (`type:feature`)
Depends on plan(10).
- `discord.py` client + optional `DISCORD_WEBHOOK_URL`; `.env.example` placeholder.
- `run_failure_sensor` posts the job name, partition, failed step and a truncated error
  message, with a link to the run if `DAGSTER_UI_URL` is set.
- Tests: message formatting; no network when the URL is unset; the sensor calls the client
  (fake).

### plan(13) — Viral-spike detection and alert (`type:feature`)
Depends on plan(11) and plan(12).
- dbt model `fct_viral_spike` (grain: `video_id, snapshot_date`) using the age-matched rule
  above, with `unique`/`not_null` tests on the grain. Extend the sample lake (more days and
  videos) so at least one spike and one non-spike are produced.
- An alert asset downstream of publish that reads today's spikes from `serving.duckdb`
  (read-only) and posts one Discord message per video. Dedupe across reruns: record sent
  `(video_id, snapshot_date)` keys (Dagster asset metadata / a small table: builder's call),
  and skip keys already sent.
- Tests: the dbt model on the sample lake; the alert asset sends once per key across two runs.

### plan(14) — Docker Compose local stack (`type:infra`)
Depends on plan(11).
- `Dockerfile` (uv-based, Python 3.12) for the Dagster code + dbt project.
- `docker-compose.yml`: `postgres` (pgvector image), `dagster-webserver` (port 3000),
  `dagster-daemon`. `dagster.yaml` using Postgres storage; secrets from `.env`.
- `docker-compose.override.yml`: bind-mount `./data` for the lake and DuckDB files.
- CI: a `docker build` job.
- Update AGENTS.md commands and README run instructions.
- Done when: `docker compose up -d` → the UI shows the full graph, and the schedule is running
  in the daemon.

### Stretch — Asset and freshness checks
Freshness check on the Bronze assets (stale if > 26 h); asset checks for row counts > 0 and
quota usage under a threshold.

## Left to the builder

- The exact retry counts and backoff, and the message wording.
- Where spike dedupe state lives (asset metadata vs a DuckDB/SQLite table) in plan(13).
- How dbt is parsed for `dagster-dbt` (`DbtProject` + `prepare_if_dev`, or a `dbt parse` in
  CI/Docker build).
- The Dockerfile layout and whether webserver/daemon share one image (expected: yes).
