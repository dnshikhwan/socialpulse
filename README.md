# SocialPulse AI

**Automated social media analytics and AI growth platform.** It tracks top creators like **MrBeast** and **IShowSpeed** every day, turns raw API data into tested historical analytics, and lets anyone ask an AI copilot questions about the numbers and what audiences are saying.

> 🚧 **Status: in development** — planning complete, Phase 1 (ingestion) in progress.
> 🌐 **Live app (coming soon):** https://socialpulse.danishikhwan.dev

An end-to-end **Data Engineering + AI + DevOps** project: daily ingestion → Parquet lake → tested dbt warehouse → incremental AI enrichment → public web app, all orchestrated, containerized, provisioned with Terraform, and deployed on Google Cloud through CI/CD.

---

## Features

- **Daily growth tracking.** Subscribers, views, likes and comments from the **YouTube Data API v3** and **Bluesky** public API, snapshotted daily so growth can be measured over time.
- **Creator dashboard.** Growth trends, engagement rates, best posting days and hours, audience sentiment, and creator-vs-creator comparison.
- **AI Growth Copilot (Text-to-SQL + RAG).** Ask *"Which MrBeast video had the highest engagement this month, and why did viewers like it?"* Exact numbers come from read-only SQL, the *why* comes from retrieved comments, and an **Under the Hood** panel shows the SQL, sources and token cost.
- **AI comment tagging.** Comments are classified as question, content request, praise or criticism, with sentiment and topic. Content hashing means each comment is only ever processed once.
- **Alerts and digest.** Discord alerts on viral spikes and pipeline failures, plus a weekly AI digest.
- **Observability tab.** Pipeline status, dbt test pass rate, AI cost guardrails, and a Polars vs. pandas benchmark.

## Architecture

```mermaid
flowchart LR
    YT["YouTube API"] --> POL["Polars ingestion"]
    BS["Bluesky API"] --> POL
    POL --> GCS[("GCS Parquet lake - Bronze")]
    GCS --> DBT["dbt + DuckDB - Silver to Gold + tests"]
    GCS --> AI["Gemini enricher"]
    AI --> PG[("Postgres + pgvector")]
    DBT --> APP["Streamlit app"]
    PG --> APP
    DAG["Dagster"] -.-> POL
    DAG -.-> DBT
    DAG -.-> AI
    DAG --> DC["Discord alerts"]
```

The full design, decision log, and trade-offs are in **[PROJECT_BLUEPRINT.md](PROJECT_BLUEPRINT.md)**.

## Tech Stack

| Layer | Tools |
|---|---|
| Ingestion | Python 3.12, **Polars**, YouTube Data API v3, Bluesky (AT Protocol) |
| Storage | **Google Cloud Storage** (date-partitioned Parquet) |
| Warehouse | **dbt Core** + **DuckDB** (BigQuery-ready) |
| Orchestration | **Dagster** |
| AI | **Gemini API**, **PostgreSQL + pgvector**, sqlglot SQL guard |
| App | **Streamlit**, Caddy (HTTPS) |
| DevOps | **Docker Compose**, **Terraform** (GCP), **GitHub Actions** (Workload Identity Federation) |

## Engineering Highlights

- **Idempotent pipeline.** Re-running any day overwrites its partition, so there are no duplicates and no double-charged AI calls.
- **History from day one.** Social APIs only return *current* numbers, so daily snapshots start before the rest of the platform exists. Growth is computed with `LAG` window functions.
- **Quality gate.** The app only sees new data after every `dbt build` test passes; it reads a published read-only copy of the warehouse.
- **Cost-aware AI.** Incremental processing is keyed on `(comment_id, content_hash)`, starter questions are cached, and per-visitor and global usage caps keep the public Copilot affordable.
- **Safe public Text-to-SQL.** Read-only connection, SELECT-only allow-listed queries, forced limits and timeouts. Retrieved text is treated as data, never as instructions.
- **Keyless deploys.** GitHub Actions authenticates to GCP through Workload Identity Federation, so no long-lived service-account keys exist.

## Roadmap

- [x] Planning, architecture and decision log
- [ ] **Phase 1:** YouTube + Bluesky ingestion, GCS lake, dbt warehouse, daily bootstrap collection
- [ ] **Phase 2:** Dagster orchestration, quality gates, Discord alerts
- [ ] **Phase 3:** Gemini comment enrichment, pgvector, Hybrid Copilot, Streamlit app
- [ ] **Phase 4:** Terraform on GCP, CI/CD deploy, public launch

## Getting Started

> Setup instructions will be added as Phase 1 lands. Planned workflow:

```bash
git clone https://github.com/dnshikhwan/socialpulse.git
cd socialpulse
cp .env.example .env        # add YouTube + Gemini API keys
uv sync
docker compose up -d        # full local stack
```

Run the daily ingestion (writes Bronze Parquet partitions to `LAKE_URI`, `./data/lake` by default):

```bash
uv run python -m socialpulse.ingestion.run                    # all sources, partition = today (UTC)
uv run python -m socialpulse.ingestion.run --sources youtube  # a subset of sources
uv run python -m socialpulse.ingestion.run --dry-run          # fetch + validate, write nothing
```

APIs only return *current* values, so `--date` is refused unless it is today; pass
`--allow-past-date` to deliberately label a partition with another date. The last line of
stdout is a JSON summary (date, rows per entity, YouTube quota units, duration, failures), and
the exit code is non-zero if any source failed.

### Daily bootstrap collection (GitHub Actions)

Until Dagster takes over (Phase 4), `.github/workflows/bootstrap-ingest.yml` runs the ingestion
every day at 00:17 UTC and writes Bronze partitions to the GCS lake
(`gs://<LAKE_BUCKET>/bronze/<source>/<entity>/date=YYYY-MM-DD/part.parquet`). It authenticates
keylessly through Workload Identity Federation (see `infra/terraform/README.md`) and needs the
repository secret `YOUTUBE_API_KEY` plus the variables `GCP_WIF_PROVIDER`, `GCP_INGEST_SA` and
`LAKE_BUCKET`. The run's JSON summary appears on the workflow run page.

Trigger it manually: `gh workflow run bootstrap-ingest.yml` (add `--ref <branch>` to test a
branch), or use the **Run workflow** button on the Actions tab. Check the result with
`gcloud storage ls gs://<LAKE_BUCKET>/bronze/youtube/channels/`.

> GitHub **pauses scheduled workflows after 60 days without repository activity**. If the
> daily runs stop, make any commit or re-enable the workflow in the Actions tab.

## Repository Guide

| Path | Purpose |
|---|---|
| `PROJECT_BLUEPRINT.md` | Architecture, decisions, roadmap, risks |
| `AGENTS.md` / `CLAUDE.md` | Instructions for AI coding agents working on this repo |
| `.github/` | Issue (plan) and PR templates |
| `.agents/skills/dev-workflow/` | Issue → branch → PR workflow skill (Antigravity + Claude Code via `.claude/skills/` stub) |

## Author

**Danish Ikhwan** · [danishikhwan.dev](https://danishikhwan.dev)
