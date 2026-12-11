# SocialPulse AI — Automated Social Media Analytics & AI Growth Platform

> **Target Roles:** Junior Data Engineer · Analytics Engineer · AI Data Engineer · Junior DevOps / Platform Engineer
> **Core Idea:** An end-to-end **Data Engineering + AI + DevOps** platform that pulls social media statistics and audience comments for **top creators (MrBeast, IShowSpeed, …)** every day (**YouTube** via its free official API; a second platform is deferred, see D16), turns them into clean historical analytics, and powers an **AI Growth Copilot + Automated Alerts** inside a **publicly deployed web app on Google Cloud** that recruiters can open from a LinkedIn post.
> **Repo:** https://github.com/dnshikhwan/socialpulse · **Live (planned):** https://socialpulse.danishikhwan.dev

---

## 0. Key Decisions (Decision Log)

| # | Decision | Choice | Why |
|---|---|---|---|
| D1 | Cloud | **Google Cloud (GCP)** | Same ecosystem as Gemini; ~$300 new-account credit; strong Terraform support; BigQuery free tier. |
| D2 | LLM + embeddings | **Gemini API via Google AI Studio (free tier)** — a Flash-class model for tagging/Copilot, Gemini embedding model for vectors | $0 at this scale. Note: the Google AI Pro subscription does **not** include API usage; free-tier inputs may be used by Google to improve products (data is public comments, acceptable). Wrapped behind one `LLMClient` interface so the provider is swappable. |
| D3 | Hosting | **One GCE VM (e2-medium, 4 GB) running Docker Compose**, provisioned by Terraform | Dagster daemon + Postgres need an always-on host; serverless can't run them. ~$25/mo after credits — set a billing budget alert. |
| D4 | Data lake | **Google Cloud Storage (GCS)** in prod, **local folder** in dev (same code, `LAKE_URI` env var) | Drops MinIO (one less service). Polars and DuckDB read/write `gs://` directly. |
| D5 | Warehouse | **DuckDB (dbt-duckdb)** primary; **BigQuery** as optional second dbt target (replaces Snowflake) | DuckDB is free and fast on the VM; BigQuery target proves cloud-warehouse portability using its free tier. |
| D6 | DuckDB concurrency | dbt builds `warehouse.duckdb`; after `dbt build` passes, Dagster **atomically publishes** a `serving.duckdb` copy; app opens it **read-only** | DuckDB allows a single writer — this avoids lock errors between the pipeline and the app. |
| D7 | Vector store | **PostgreSQL + pgvector**, same Postgres instance also stores Dagster run history and Copilot usage counters | One Postgres does three jobs; keeps a real reason for it to exist. Copilot merges SQL (DuckDB) + vector (Postgres) results in Python. |
| D8 | Incremental AI key | **`(comment_id, content_hash)`** | `comment_id` alone misses edits; hash alone wrongly skips identical comments from different people. |
| D9 | Public Copilot access | **Anyone, with limits** — cached starter prompts (0 tokens), per-visitor cap, global daily cap → friendly "demo limit reached" | Recruiters get the full experience; Gemini quota can't be drained. |
| D10 | History bootstrap | **Daily ingestion starts in Week 1 via a scheduled GitHub Actions job writing to GCS**, before the VM exists | APIs only return *current* numbers — history can't be backfilled, so the clock must start early. Dagster takes over in Phase 2. **History collection started 2026-12-06** (first successful run). |
| D11 | Agent instructions | **`AGENTS.md`** is the single source; `CLAUDE.md` contains only `@AGENTS.md` | Works with both Claude Code and Antigravity without drift. |
| D12 | Tracked accounts | **Top creators** — starting with **MrBeast** and **IShowSpeed** on YouTube — listed in a config file (`config/tracked_accounts.yml`), not hard-coded | Recognizable names make the demo instantly interesting; adding/removing a creator is a one-line change. |
| D13 | Comment sampling | Per video published in the last 30 days: up to **300 top comments** (`order=relevance`) per day | Mega-creators get 100k+ comments per video — fetching all would blow the YouTube quota and Gemini free-tier limits. Sampling top comments still captures what the audience is saying. |
| D14 | Public URL | **`socialpulse.danishikhwan.dev`** (A record → VM static IP), HTTPS via Caddy + Let's Encrypt | Own domain looks professional; `.dev` requires HTTPS, which Caddy handles automatically. |
| D15 | GCS access from Python | **`gcsfs` (via `fsspec`) for `gs://` reads/writes** in `lake.py`; Polars only does the Parquet encoding | Polars' built-in `object_store` client can't read Workload Identity Federation (`external_account`) credentials, which D10's keyless GitHub Actions job uses. `gcsfs` goes through google-auth, which supports WIF and local `gcloud` ADC. Found when the first CI run failed with `unknown variant external_account`. |
| D16 | Second platform | **Bluesky deferred; YouTube is the only source for now.** A second platform may be added later as a new plan | Checked in plan(8) (#9): MrBeast and IShowSpeed have no genuine Bluesky accounts (`mrbeast.bsky.social` has 0 posts, `ishowspeed.bsky.social` is suspended), and Bluesky's audience is a poor fit for a Malaysian-focused demo. Big Malaysian platforms (TikTok, Instagram, Facebook, X) have no free public read API; Reddit or Telegram public channels are the realistic candidates. The `bluesky/*` Bronze schemas and the `bluesky_handle` config field stay as unused placeholders until a decision is made. |
| D17 | Orchestration libraries | **`dagster` + `dagster-webserver` + `dagster-dbt`** (plus `dagster-postgres` when Compose lands). `dbt-core`/`dbt-duckdb` move from dev to runtime dependencies, since Dagster runs dbt in the pipeline | `dagster-dbt` reads the dbt manifest so every model, seed and test is its own asset, and dbt sources map onto the Bronze ingestion assets: the UI shows one lineage graph from the YouTube API to the marts. Running `dbt build` as a plain subprocess would show one opaque box. Ingestion assets are daily partitioned and include the current day (`end_offset=1`), because only today can be ingested; dbt assets are unpartitioned and rebuild from every Bronze partition. Logged in plan(10) (#28). |

---

## 1. What Is SocialPulse AI? (Plain English)

Creators, brands, and developers post content every day—but platform analytics rarely show *why* something went viral, what hundreds of commenters are actually asking for, or track competitor growth cleanly in one place.

**SocialPulse AI** solves that automatically every day:

1. **Automated Daily Social Data Collection (Free Official APIs):**
   - **YouTube Data API v3:** Channel subscribers, total views, video views/likes/comments, publish timestamps, descriptions, and **viewer comments**.
2. **Fast Processing & Lakehouse Storage (`Polars` + Parquet on GCS):** Polars cleans nested API JSON, enforces schemas, hashes comment text, and writes date-partitioned **Parquet** to **Google Cloud Storage**.
3. **Historical Analytics Warehouse (`dbt Core` + `DuckDB`, BigQuery-ready):** A tested **Bronze → Silver → Gold** warehouse tracking daily follower growth, engagement rates, viral velocity, and best posting days/hours.
4. **Actionable AI Layer (Gemini — Not Just a Chatbot Wrapper):**
   - **Auto-Comment Tagger:** Classifies new comments into `question`, `content_request`, `praise`, `criticism`, `other` + sentiment + topic, as validated structured JSON.
   - **Incremental Embeddings (`pgvector`):** Only new or edited comments are embedded — already-processed comments cost **0 tokens**.
   - **Hybrid AI Growth Copilot (Text-to-SQL + RAG):** Exact numbers from read-only SQL + audience quotes from vector search, with the SQL and sources shown.
   - **Proactive Alerts & Weekly AI Digest** to Discord.
5. **Live Public Web App + Production DevOps:** A 3-tab Streamlit app on a public HTTPS URL, backed by **Dagster**, **Docker Compose**, **Terraform (GCP)**, and **GitHub Actions CI/CD**.

---

## 2. Beginner's Glossary

| Concept | Tool We Use | Plain-English Meaning |
|---|---|---|
| **Ingestion** | Python + **Polars** | Pulling stats & comments from YouTube, cleaning them in memory, saving as **Parquet**. |
| **Why Polars?** | **Polars** (Rust) | Multi-threaded, lower RAM than pandas, **lazy evaluation** optimizes the whole query before running it. |
| **Data Lake** | **Google Cloud Storage** | Cloud "hard drive" keeping every daily snapshot so history can be re-processed anytime. |
| **Medallion Architecture** | Bronze → Silver → Gold | **Bronze:** raw daily snapshots. **Silver:** cleaned, typed, deduplicated. **Gold:** business tables (`engagement_rate`, `follower_growth_7d`, `top_comment_requests`). |
| **Transformation & Testing** | **dbt Core** | Modular SQL models with automated data-quality tests (e.g., *views can never be negative or null*). |
| **Data Warehouse (OLAP)** | **DuckDB** *(+ optional BigQuery)* | Analytics database built for fast trends and aggregations. |
| **Orchestrator** | **Dagster** | Schedules daily runs, orders steps, retries failed calls, re-processes past partitions, shows a lineage graph. |
| **Idempotency** | Design pattern | Re-running a day produces the **same** result — no duplicate rows, no double-charged AI calls. |
| **Vector Database** | **PostgreSQL + pgvector** | Stores comments as vectors so the AI can search by *meaning*. |
| **Hybrid AI (SQL + RAG)** | Gemini + SQL + vector search | **SQL** gives exact metrics; **RAG** reads real comments so the AI can explain *why*. |
| **Containerization** | **Docker Compose** | The whole platform boots with `docker compose up`, locally and on the VM. |
| **Infrastructure as Code** | **Terraform** | VM, bucket, service accounts, secrets, firewall, and budget alert defined in code. |
| **CI/CD** | **GitHub Actions** | Lint, tests, `dbt build`, `terraform validate` on every push; build & deploy on `main`. |
| **Observability** | Discord alerts + metrics tab | Pipeline health, test pass rate, token usage, and failure alerts. |

---

## 3. End-to-End Architecture

```mermaid
flowchart TB
    subgraph Sources["1. Social APIs (free, official)"]
        YT["YouTube Data API v3"]
    end

    subgraph Lake["2. Ingestion & Lake (Bronze)"]
        POL["Python + Polars (validate, hash, dedupe)"]
        GCS["Google Cloud Storage (date-partitioned Parquet)"]
    end

    subgraph VM["GCE VM — Docker Compose"]
        subgraph Warehouse["3. Warehouse & AI Enrichment"]
            DBT["dbt Core + DuckDB (warehouse.duckdb)"]
            SERVE["serving.duckdb (read-only copy)"]
            ENR["Comment Enricher (Gemini)"]
            PG["PostgreSQL + pgvector (embeddings, Dagster runs, usage caps)"]
        end
        DAG["Dagster (daily schedule, lineage, retries)"]
        APP["Streamlit 3-tab app"]
        CADDY["Caddy (HTTPS reverse proxy)"]
    end

    subgraph Ext["External"]
        GEM["Gemini API (AI Studio)"]
        DISCORD["Discord (alerts + weekly digest)"]
        BQ["BigQuery (optional dbt target)"]
    end

    subgraph DevOps["DevOps"]
        TF["Terraform (VM, GCS, IAM, Secrets, budget)"]
        GHA["GitHub Actions (CI + build to Artifact Registry + deploy)"]
    end

    YT --> POL --> GCS
    GCS --> DBT --> SERVE --> APP
    GCS --> ENR --> PG
    ENR <--> GEM
    PG --> APP
    APP <--> GEM
    DAG -.-> POL & DBT & ENR
    DAG --> DISCORD
    DBT -.-> BQ
    CADDY --> APP
    TF -.-> VM & GCS
    GHA -.-> VM
```

**Service layout on the VM (Docker Compose):** `caddy`, `app` (Streamlit), `dagster-webserver`, `dagster-daemon`, `postgres` (pgvector). The Dagster UI is **not public** — reached via SSH tunnel / IAP.

---

## 4. One Day in the Life of SocialPulse AI

1. **08:00 (Dagster schedule):** daily partition for today starts.
2. **Pull & Clean (Polars):** for each account in `tracked_accounts.yml`, fetch channel/profile stats, recent videos/posts, and a capped sample of top comments (D13). Flatten JSON, enforce schema, compute SHA-256 `content_hash`, write `gs://<bucket>/bronze/<source>/<entity>/date=YYYY-MM-DD/part.parquet`. Re-running the same date **overwrites** that partition (idempotent).
3. **Transform & Test (dbt + DuckDB):**
   - **Silver:** deduplicate snapshots, standardize IDs/timestamps.
   - **Gold:** daily follower deltas (`LAG` window functions), `engagement_rate = (likes + comments) / views`, `viral_velocity`, posting-time heatmaps.
   - `dbt build` runs models + tests; **only if all pass**, Dagster publishes `serving.duckdb` (copy + atomic rename).
4. **AI Enrichment (incremental):** select comments whose `(comment_id, content_hash)` is not in Postgres → Gemini returns validated JSON (`{"intent": "content_request", "sentiment": "positive", "topic": "Docker tutorial"}`) → store tags + embeddings. Batched, rate-limit aware, retried with backoff.
5. **Outputs:**
   - **Dashboard** refreshes; **starter-prompt answers are pre-computed and cached** for the day.
   - **Alert:** a video with 24h views ≥ 3× its channel's trailing median → Discord. Sundays → **Weekly AI Digest**.
   - **Retention job:** deletes raw comment text older than the YouTube policy window (see §10).

---

## 5. The Live Web App (LinkedIn Showcase)

### Tab 1: Creator & Social Pulse
- Creator switcher (MrBeast, IShowSpeed, … from `tracked_accounts.yml`) + side-by-side creator comparison.
- KPI cards: Followers (+7d delta), Avg Engagement Rate, Top Post This Week, Audience Sentiment.
- Charts: growth over time, engagement by posting day/hour, comment sentiment & topic breakdown, *Top Audience Requests This Week*.
- "Data collected since <date>" badge — honest about history length.

### Tab 2: AI Growth Copilot (Hybrid Text-to-SQL + RAG)
- Clickable starter prompts (served from **cache**, 0 tokens):
  - *"Which MrBeast video had the highest engagement rate this month, and why did viewers like it?"*
  - *"What are IShowSpeed's viewers asking for most in the comments this week?"*
  - *"Compare MrBeast and IShowSpeed subscriber growth over the last 14 days."*
- Free-text questions, protected by **usage limits** (D9):
  - **Per visitor:** e.g. 5 questions/day (keyed on session + client IP from Caddy).
  - **Global:** e.g. 150 questions/day; counters in Postgres; then a friendly "demo limit reached — try the starter prompts" message.
  - Input length cap; questions unrelated to the data get a polite refusal.
- **SQL safety:** `serving.duckdb` opened `read_only`; generated SQL parsed with `sqlglot` — single `SELECT` only, allow-listed Gold tables, forced `LIMIT`, query timeout.
- **"Under the Hood" expander:** generated SQL, retrieved comments, tokens used, latency.

### Tab 3: Engineering & Observability
- Last Dagster run status & time, `dbt` test pass rate (e.g. `24/24 passing`).
- **Polars vs. pandas benchmark** (on a synthetic dataset scaled to ~10M rows from real schemas — tiny real data would show no difference).
- **AI cost guardrails:** comments processed vs. skipped by hashing (% tokens saved), Copilot usage vs. caps.

---

## 6. Repository Structure

```text
socialpulse/
├── AGENTS.md                     # Shared instructions for AI coding agents (Claude Code + Antigravity)
├── CLAUDE.md                     # Contains only: @AGENTS.md
├── PROJECT_BLUEPRINT.md          # This document
├── README.md                     # Portfolio showcase, live link, architecture, setup
├── docker-compose.yml            # caddy, app, dagster-webserver, dagster-daemon, postgres
├── docker-compose.override.yml   # Local dev tweaks (local lake folder, exposed ports)
├── Caddyfile
├── pyproject.toml                # uv-managed deps
├── .env.example
├── config/tracked_accounts.yml   # Creators to track (YouTube handles / channel IDs)
├── .github/workflows/
│   ├── ci.yml                    # ruff, pytest, dbt build (sample data), terraform fmt/validate, docker build
│   ├── deploy.yml                # on main: build → Artifact Registry → deploy to VM
│   └── bootstrap-ingest.yml      # Phase 1 daily cron ingestion to GCS (retired after Phase 2)
├── src/socialpulse/
│   ├── config.py                 # Settings from env (pydantic-settings)
│   ├── ingestion/                # youtube_client.py, processor.py, lake.py
│   ├── ai/                       # llm_client.py, enricher.py, embeddings.py, copilot.py, sql_guard.py, digest.py, usage_limits.py
│   ├── orchestration/            # Dagster definitions, assets, schedules, sensors, alerts
│   └── app/                      # Streamlit app (main.py + tabs/)
├── warehouse/dbt_socialpulse/    # models/{staging,intermediate,marts}, tests, profiles (duckdb + bigquery)
├── benchmarks/                   # benchmark_polars_vs_pandas.py
├── infra/terraform/              # GCP: VM, static IP, firewall, GCS, service accounts, Secret Manager, Artifact Registry, budget
└── tests/                        # unit tests, SQL-guard tests, idempotency tests
```

---

## 7. Build Roadmap

Each phase lists **Core** (must ship) and **Stretch** (if time allows).

### Phase 1 — Ingestion, Lake & Warehouse (Week 1)
- **Core:**
  - Repo setup: `uv`, `ruff`, `pytest`, `AGENTS.md`, `.env.example`.
  - Polars extractors for YouTube (use the channel's **uploads playlist** via `playlistItems`, never `search.list` — 100 quota units per call). A second platform is deferred (D16).
  - Lake writer for local folder + GCS (`LAKE_URI`).
  - **Minimal Terraform:** GCS bucket + ingestion service account (+ Terraform state bucket).
  - **`bootstrap-ingest.yml`:** daily GitHub Actions cron writing to GCS — **history starts accumulating this week.**
  - dbt-duckdb staging → marts with tests.
- **Milestone:** real accounts in clean, tested tables; daily snapshots landing in GCS.

### Phase 2 — Orchestration & Alerting (Week 2)
- **Core:** Dagster assets (daily partitioned), schedule, retries; `dbt build` gate + `serving.duckdb` publish; Discord failure + viral-spike alerts; Docker Compose for the full stack locally.
- **Stretch:** freshness checks, Dagster asset checks.
- **Milestone:** Dagster lineage graph running daily on schedule locally.

### Phase 3 — AI Layer & Web App (Week 3)
- **Core:** Gemini `LLMClient`; incremental comment enricher + pgvector embeddings; Hybrid Copilot with SQL guard, cached starter prompts, usage limits; 3-tab Streamlit app.
- **Stretch:** Weekly AI Digest; Polars vs. pandas benchmark.
- **Milestone:** full product working locally.

### Phase 4 — Deploy to GCP & Launch (Week 4)
- **Core:** Terraform the rest (VM, static IP, firewall 80/443, Artifact Registry, Secret Manager, billing budget alert); DNS A record `socialpulse.danishikhwan.dev` → static IP (manual at the DNS provider, or Terraform if the provider supports it); Caddy HTTPS; `deploy.yml` (GitHub OIDC → **Workload Identity Federation**, no JSON keys); migrate bootstrap history into the Dagster-managed lake; retire `bootstrap-ingest.yml`.
- **Stretch:** BigQuery dbt target; uptime check.
- **Milestone:** public HTTPS URL; record demo; publish on LinkedIn.

> Realistic note: 4 weeks is tight for a junior. Ship **Core** first; Stretch items can land after launch.

---

## 8. Cost & Budget

| Item | Expected cost |
|---|---|
| GCE e2-medium VM + disk + static IP | ~$25–30/mo (covered by new-account credit at first) |
| GCS (a few GB) | < $1/mo |
| Gemini API (AI Studio free tier) | $0 within free-tier rate limits |
| BigQuery (optional) | $0 within free tier |
| Domain | $0 extra — subdomain of existing `danishikhwan.dev` |

Guardrails: Terraform-managed **billing budget alert** (e.g. at $10 / $25 / $40), Copilot usage caps (D9). *Verify current prices and free-tier limits before launch.*

---

## 9. LinkedIn Launch Kit

### 45-Second Demo Video
1. **0:00–0:12:** Open the live URL → switch accounts, growth charts & sentiment breakdown.
2. **0:12–0:28:** Ask the Copilot *"Which videos got the highest engagement and what are viewers asking for?"* → expand **Under the Hood** (SQL + source comments + tokens).
3. **0:28–0:38:** Dagster lineage graph, green `dbt` tests, Polars vs. pandas chart.
4. **0:38–0:45:** Green GitHub Actions CI/deploy + `terraform apply` output.

### LinkedIn Post Template
> I built **SocialPulse AI** — a live Social Media Analytics & AI Growth Platform that tracks top creators like MrBeast and IShowSpeed daily, analyzes what their audiences say with AI, and lets anyone chat with the metrics. Try it: https://socialpulse.danishikhwan.dev
>
> Under the hood:
> • **Polars + Parquet lake on GCS:** daily API snapshots, idempotent partitions (**X× faster, Y% less memory than pandas** in my benchmark).
> • **Tested medallion warehouse:** dbt Core + DuckDB (BigQuery-ready) with automated data-quality gates.
> • **Cost-aware AI:** content hashing so only new comments hit Gemini; Hybrid Text-to-SQL + RAG Copilot with read-only SQL guardrails and usage caps.
> • **DevOps on GCP:** Dagster, Docker Compose, Terraform, GitHub Actions with keyless Workload Identity deploys, Discord alerts.
>
> Code & architecture: `[GitHub link]` — feedback from Data & DevOps engineers welcome!
> `#DataEngineering #DevOps #Polars #dbt #Dagster #GCP #AI #Terraform`

### Resume Bullets (fill X/Y with measured numbers)
- *Built and deployed **SocialPulse AI** on **GCP**, an automated social analytics + AI platform (**Polars, dbt, DuckDB, Dagster, pgvector, Gemini**) ingesting the YouTube Data API daily into a partitioned Parquet lake on GCS with idempotent re-runs and gated `dbt` data-quality tests.*
- *Benchmarked Polars lazy transformations against pandas, achieving X× faster processing and Y% lower peak memory on a 10M-row dataset.*
- *Engineered a Hybrid **Text-to-SQL + RAG** copilot with read-only SQL validation, response caching, and per-user/global usage caps; content hashing eliminated redundant LLM and embedding calls.*
- *Provisioned infrastructure with **Terraform** and automated CI/CD with **GitHub Actions** (keyless Workload Identity Federation), Docker Compose deployments, and Discord alerting.*

---

## 10. Risks & Items to Verify

| Risk | Mitigation |
|---|---|
| **History can't be backfilled** (APIs return current values only) | D10: bootstrap ingestion in Week 1. |
| **YouTube API data-retention policy** (stored API data must be refreshed or deleted within a time window — reportedly 30 days) | **Verify the current YouTube API Services Developer Policies before launch.** Planned: retention job deletes raw comment text/embeddings past the window; keep only aggregated, anonymized metrics if the policy allows. |
| YouTube quota (10,000 units/day) | Uploads playlist + batched `videos.list` (50 IDs/call); never `search.list`; comment sampling cap (D13). |
| ~~Creators may not be on Bluesky~~ | **Resolved (D16):** verified in plan(8) that they aren't; Bluesky deferred. Verify handles the same way before adding any future platform. |
| Mega-creator comment volume vs. Gemini free tier | D13 cap + batch many comments per Gemini request; enricher stops gracefully at a daily token budget and resumes next run. |
| Gemini free-tier rate limits | Batch + backoff in enricher; incremental hashing; Copilot caches & caps. |
| Copilot prompt injection / unsafe SQL | Read-only DB, `sqlglot` SELECT-only allow-list, `LIMIT`, timeout; comments treated as data, never instructions. |
| DuckDB writer lock | D6 serving copy. |
| Secrets in a **public repo** | `.gitignore` for `.env`; Secret Manager in prod; Workload Identity (no JSON keys). |
| VM cost after credits | Budget alerts; can move to a cheaper VPS later — Terraform + Compose keep it portable. |

---

## 11. Interview Questions You'll Be Ready For

1. **"Why Polars instead of pandas?"** → Multi-threaded Rust engine, lower memory, Arrow interop with DuckDB/Parquet, lazy query optimization — backed by your own benchmark.
2. **"How do you track growth when APIs only give current numbers?"** → Append-only daily Bronze snapshots partitioned by date, deduplicated in Silver, diffed with `LAG` in Gold — and you started collecting on day one because history can't be backfilled.
3. **"Why Text-to-SQL + RAG instead of just RAG?"** → SQL gives exact metrics without LLM arithmetic; vector search summarizes what people actually said.
4. **"How do you stop LLM costs exploding?"** → `(comment_id, content_hash)` incremental processing, cached starter answers, per-user and global caps.
5. **"How do you keep a public Text-to-SQL endpoint safe?"** → Read-only connection, SQL parsing with an allow-list, limits/timeouts, and treating retrieved text as untrusted data.
6. **"How do you prevent bad data reaching the dashboard?"** → Polars schema validation + `dbt build` tests gating the `serving.duckdb` publish, plus Discord alerts.
7. **"How did you deploy it?"** → Terraform-provisioned GCE VM, Docker Compose, images in Artifact Registry, GitHub Actions deploying via Workload Identity Federation — no long-lived keys.
8. **"Could it scale to a cloud warehouse?"** → Yes: the lake is already on GCS, and the dbt project has a BigQuery target.
