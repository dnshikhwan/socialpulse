# SocialPulse AI — Automated Social Media Analytics & AI Growth Platform

> **Target Roles:** Junior Data Engineer · Analytics Engineer · AI Data Engineer · Junior DevOps / Platform Engineer  
> **Core Idea:** An end-to-end **Data Engineering + AI + DevOps** platform that pulls live social media statistics and audience comments every day (**YouTube + Bluesky**, 100% free official APIs), turns them into clean historical analytics, and powers an **AI Growth Copilot + Automated Alerts** inside a sleek web dashboard you can demo on LinkedIn.

---

## 1. What Is SocialPulse AI? (Plain English)

Creators, brands, and developers post content every day—but platform analytics rarely show *why* something went viral, what hundreds of commenters are actually asking for, or track competitor growth cleanly in one place.

**SocialPulse AI** solves that automatically every day:

1. **Automated Daily Social Data Collection (Free Official APIs):**
   - **YouTube Data API v3:** Channel subscribers, total views, video views/likes/comments, publish timestamps, video descriptions, and **viewer comments**.
   - **Bluesky API (AT Protocol):** Profile followers, post likes/reposts/replies, and full post/reply text.
   *(Both APIs are 100% free, official, and reliable—no broken scrapers or $200/mo X API paywalls.)*
2. **Fast Processing & Lakehouse Storage (`Polars` + Parquet/MinIO):**
   - Uses **Polars** (the modern Rust-powered replacement for pandas) to clean nested API JSON, deduplicate daily snapshots, hash comment text, and save compressed **Parquet** files to cloud-style object storage (**MinIO locally / AWS S3 in cloud**).
3. **Historical Analytics Warehouse (`dbt Core` + `DuckDB` / optional `Snowflake`):**
   - Builds a tested **Bronze → Silver → Gold** warehouse tracking daily follower growth, engagement rates, viral velocity, and best posting days/hours.
4. **Actionable AI Layer (Not Just a Chatbot Wrapper):**
   - **Auto-Comment Tagger (Daily Background AI):** Automatically classifies new comments into structured tags (`Question`, `Content Request`, `Praise`, `Criticism`) + `sentiment` so users never have to read 500 comments manually.
   - **Incremental Vector Embeddings (`pgvector`):** Hashes text with Polars so only *new* comments/posts are embedded—zero wasted API tokens.
   - **Hybrid AI Growth Copilot (Text-to-SQL + RAG):** Combines **exact numbers from SQL** with **audience comments from RAG** to answer *"What performed best this month, why, and what should I post next?"* with clickable proof.
   - **Proactive Alerts & Weekly AI Digest:** Automatically sends a Discord/Slack alert on viral spikes, engagement drops, or a weekly AI briefing with top audience questions and content ideas.
5. **Visual Web Product + Production DevOps:**
   - Interactive 3-tab web dashboard built to shine in a **45-second LinkedIn demo video**, backed by **Dagster**, **Docker Compose**, **Terraform**, and **GitHub Actions CI/CD**.

---

## 2. Beginner's Glossary — Every Concept Explained Simply

| Concept | Tool We Use | Plain-English Meaning |
|---|---|---|
| **Ingestion** | Python + **Polars** | Pulling live stats & comments from YouTube/Bluesky APIs, cleaning them fast in memory, and saving them as **Parquet** files. |
| **Why Polars?** | **Polars** (Rust) | Much faster and uses far less RAM than `pandas`. Uses **Lazy Evaluation** to automatically optimize data transformations before executing. |
| **Object Storage / Data Lake** | **MinIO** (local) / **AWS S3** | Cloud "hard drive" storing raw daily snapshots forever so you can track historical growth and re-process data anytime. |
| **Medallion Architecture** | Bronze → Silver → Gold | Industry pattern for clean data:<br>• **Bronze:** Raw untouched daily API snapshots.<br>• **Silver:** Cleaned, typed, deduplicated accounts, posts, and comments.<br>• **Gold:** Business-ready tables (`engagement_rate`, `7d_follower_growth`, `top_comment_requests`). |
| **Transformation & Testing** | **dbt Core** + SQL | Modular SQL transformations with automated data-quality tests (e.g., *"views and likes can never be negative or null"*). |
| **Data Warehouse (OLAP)** | **DuckDB** *(+ optional Snowflake)* | Analytics database built for fast trends, aggregations, and comparisons over time. |
| **Orchestrator** | **Dagster** | Schedules your daily pulls, runs steps in the right order, retries failed API calls, supports backfills, and renders a visual lineage graph. |
| **Idempotency** | Design pattern | Running today's pipeline twice produces the **exact same clean data** with zero duplicate rows or double-charged AI calls. |
| **Vector Database** | **PostgreSQL + `pgvector`** | Stores posts & audience comments as vectors so the AI can search by *meaning* (e.g., finding every comment asking for a tutorial). |
| **Hybrid AI (SQL + RAG)** | LLM + SQL + Vector Search | **SQL** gives exact metrics (`views`, `engagement_rate`); **RAG** reads actual audience comments & captions so the AI explains *why*. |
| **Containerization** | **Docker & Docker Compose** | Packages all services so the entire platform boots on any laptop with one command (`docker compose up`). |
| **Infrastructure as Code (IaC)** | **Terraform** | Defines cloud resources (S3 buckets, IAM permissions, DB/Snowflake) in code instead of manual console clicking. |
| **CI/CD** | **GitHub Actions** | Automatically runs unit tests, `dbt test`, linting, and `terraform validate` every time you push code to GitHub. |
| **Observability** | Alerts + Metrics | Tracks pipeline health, data test pass rates, Polars speed, and LLM token cost—alerting you on Discord/Slack if anything breaks. |

---

## 3. End-to-End System Architecture

```mermaid
flowchart TB
    subgraph Sources["1. Live Social Media APIs (100% Free Official)"]
        YT["YouTube Data API v3 (Channels, Videos, Stats, Comments)"]
        BSKY["Bluesky API (Profiles, Posts, Likes, Reposts, Replies)"]
    end

    subgraph Ingestion["2. Fast Ingestion & Lakehouse (Bronze)"]
        POL["Python + Polars (Clean, Validate, Hash Text, Deduplicate)"]
        S3["MinIO / AWS S3 (Daily Partitioned Parquet Files)"]
    end

    subgraph Warehouse["3. Warehouse, Modeling & AI Enrichment (Silver -> Gold)"]
        DBT["dbt Core + DuckDB / Snowflake (Growth Metrics + Data Quality Tests)"]
        LLM["Background AI Enricher (Comment Tags, Sentiment, Content Requests)"]
        VEC["PostgreSQL + pgvector (Incremental Comment & Post Embeddings)"]
    end

    subgraph Orchestration["4. Orchestration, Alerts & Actions"]
        DAG["Dagster (Daily Schedules, Asset Lineage, Backfills)"]
        ALERT["Discord / Slack (Viral Spike Alerts + Weekly AI Digest + Failure Alerts)"]
    end

    subgraph Product["5. Interactive Web App (LinkedIn Showcase)"]
        UI["Web Dashboard (Streamlit)"]
        DASH["Tab 1: Social Growth & Engagement Dashboard"]
        COPILOT["Tab 2: Hybrid AI Growth Copilot (SQL + RAG)"]
        OPS["Tab 3: Pipeline Health, dbt Tests & Polars Benchmark"]
    end

    subgraph DevOps["6. DevOps Lifecycle"]
        DOCKER["Docker Compose (1-Command Local Boot)"]
        TF["Terraform (Cloud IaC: AWS S3, IAM, DB)"]
        GHA["GitHub Actions CI/CD (pytest, ruff, dbt test, terraform validate)"]
    end

    YT & BSKY --> POL
    POL --> S3
    S3 --> DBT
    S3 --> LLM
    LLM --> DBT
    LLM --> VEC
    DAG -.-> POL & DBT & LLM & VEC
    DAG --> ALERT
    DBT --> DASH & COPILOT & OPS
    VEC --> COPILOT
    UI --- DASH & COPILOT & OPS
```

---

## 4. Concrete Walkthrough: One Day in the Life of SocialPulse AI

Here is exactly what happens every day once a user adds their YouTube channel (or Bluesky handle):

1. **Daily Schedule (Dagster):** Every day at 08:00 (or on demand), Dagster kicks off the pipeline.
2. **Pull & Clean (Python + Polars):**
   - Fetches updated subscriber/follower counts, latest video/post metrics (`views`, `likes`, `comments`, `reposts`), and new audience comments.
   - **Polars** flattens the JSON, enforces clean schemas, computes a SHA-256 `content_hash` on every comment, and writes a daily partitioned Parquet snapshot to **MinIO/S3** (`bronze/youtube_videos/date=2026-12-05/`).
3. **Transform & Validate (dbt Core + DuckDB/Snowflake):**
   - **Silver layer** deduplicates snapshots and standardizes timestamps/IDs.
   - **Gold layer** computes daily follower deltas, `engagement_rate = (likes + comments) / views`, `viral_velocity`, and best posting day/hour heatmaps.
   - `dbt test` verifies data integrity before updating the dashboard.
4. **Background AI Enrichment (Incremental & Cheap):**
   - Compares `content_hash` against existing records in **`pgvector`**.
   - For **new comments only**, calls the LLM to extract structured JSON (`{"intent": "content_request", "sentiment": "positive", "topic": "Docker tutorial"}`) and stores vector embeddings in `pgvector`. Already-processed comments cost **0 tokens**.
5. **Actionable Outputs (Dashboard + Copilot + Alerts):**
   - **Dashboard** updates with fresh growth charts and a *"Top Audience Requests This Week"* widget.
   - **Proactive Alert:** If a video's 24-hour views jump 3× above normal—or every Sunday morning—Dagster triggers an **AI Digest** to Discord/Slack summarizing top wins and next content ideas.
   - **AI Growth Copilot:** User asks *"Which videos got the highest engagement rate this month, and what are commenters asking me to make next?"* → Runs a safe **read-only SQL query** for exact rankings + **vector search** over comments → Returns verified stats + quotes + content ideas!

---

## 5. What Makes This Awesome to Post on LinkedIn

Instead of showing terminal logs, you showcase a **3-Tab SaaS-Style Web App**:

### Tab 1: **Creator & Social Pulse (Live Analytics Dashboard)**
- Account switcher (track your own channel/handle + benchmark against 2–3 favorite tech creators).
- KPI cards: Followers/Subscribers (+7d delta), Avg Engagement Rate, Top Post This Week, Audience Sentiment Score.
- Interactive charts: Growth over time, Engagement by Posting Day/Hour, Comment Sentiment & Topic Breakdown.

### Tab 2: **AI Growth Copilot (Hybrid Text-to-SQL + RAG)**
- Interactive chat with clickable starter prompts:
  - *"Which of my videos had the highest engagement rate and why did viewers like it?"*
  - *"List the top 5 questions or tutorial requests from my comments this week."*
  - *"Compare my performance on YouTube vs. Bluesky over the last 14 days."*
- **"Under the Hood" expander (the recruiter hook):** Shows the **generated SQL query**, **retrieved viewer comments**, and **token cost/latency** so hiring managers see real engineering—not AI magic tricks.

### Tab 3: **Engineering & Observability (The Data + DevOps Flex)**
- Live Dagster last-run status & `dbt` test pass rate (`e.g., 18/18 tests passing`).
- **Polars vs. Pandas Benchmark Chart:** Measured runtime & peak RAM usage on your own social dataset.
- **AI Cost Guardrails:** Total comments processed vs. duplicates skipped by content hashing (`% tokens saved`).

---

## 6. Planned Repository Structure

```text
socialpulse-ai/
├── PROJECT_BLUEPRINT.md          # This master guide
├── README.md                     # Portfolio showcase + architecture + 1-command setup
├── docker-compose.yml            # Local stack (MinIO, Postgres+pgvector, Dagster, Web App)
├── pyproject.toml                # Dependencies (polars, duckdb, dagster, dbt, streamlit)
├── .env.example                  # Safe template for YouTube/LLM/Discord keys
├── .github/
│   └── workflows/
│       └── ci.yml                # GitHub Actions: ruff, pytest, dbt test, terraform validate
├── ingestion/                    # Python + Polars social extractors & Parquet writers
│   ├── youtube_client.py
│   ├── bluesky_client.py
│   └── polars_processor.py
├── orchestration/                # Dagster assets, daily schedules, viral & failure alerts
│   └── socialpulse_dagster/
├── warehouse/                    # dbt Core project (Bronze -> Silver -> Gold + tests)
│   └── dbt_socialpulse/
│       ├── models/
│       │   ├── staging/
│       │   └── marts/
│       └── tests/
├── ai_layer/                     # Comment tagger, pgvector embeddings, Hybrid Copilot, Digest
│   ├── comment_enricher.py
│   ├── embeddings.py
│   ├── copilot.py
│   └── weekly_digest.py
├── app/                          # 3-tab interactive Web App (Streamlit)
│   └── main.py
├── benchmarks/                   # Reproducible Polars vs. Pandas speed & RAM benchmark
│   └── benchmark_polars_vs_pandas.py
├── infra/                        # Terraform IaC (AWS S3, IAM, optional Snowflake/RDS)
│   └── terraform/
└── tests/                        # Unit tests & SQL-safety / AI guardrail tests
```

---

## 7. Beginner-Friendly 4-Phase Build Roadmap

### Phase 1 — Live Social Ingestion & Analytics Warehouse (Week 1)
- Set up `docker-compose.yml` (**MinIO** + **PostgreSQL `pgvector`**).
- Build Python + **Polars** extractors for **YouTube Data API v3** and **Bluesky API**.
- Save daily partitioned **Parquet** snapshots into MinIO.
- Build **dbt Core + DuckDB** models (`staging` → `marts`) with automated `dbt test` quality checks.
- **Milestone:** Real social media accounts tracked in clean, tested SQL tables.

### Phase 2 — Daily Automation & Alerting (Week 2)
- Orchestrate ingestion + dbt models as **Dagster Software-Defined Assets**.
- Configure daily schedules, retries, and idempotent date-partition backfills.
- Add Discord/Slack webhook alerts for pipeline failures and viral engagement spikes.
- **Milestone:** Visual Dagster lineage graph running automatically on schedule.

### Phase 3 — AI Layer & Visual Web Dashboard (Week 3)
- Build the incremental **AI Comment Tagger** + **`pgvector`** embedding pipeline (skipping unchanged text via SHA-256 hashing).
- Build the **Hybrid Growth Copilot** (read-only Text-to-SQL + comment RAG with citations) and **Weekly AI Digest**.
- Build the 3-tab **Streamlit Web App** + run your **Polars vs. Pandas** benchmark.
- **Milestone:** A live, interactive, LinkedIn-demo-ready product.

### Phase 4 — DevOps, Cloud IaC & LinkedIn Launch (Week 4)
- Write **Terraform** configs (`infra/terraform/`) for AWS S3, least-privilege IAM, and optional Snowflake/cloud DB.
- Add **GitHub Actions CI/CD** running `ruff`, `pytest`, `dbt test`, Docker build check, and `terraform validate`.
- *(Optional)* Add a Snowflake dbt target profile to verify cloud warehouse portability during a free trial.
- Record a 45-second demo video and publish on GitHub + LinkedIn!

---

## 8. LinkedIn Launch Kit

### 45-Second Demo Video Blueprint
1. **0:00–0:12:** Open **SocialPulse AI** → switch accounts, show live subscriber/engagement charts & audience sentiment breakdown.
2. **0:12–0:28:** Ask the **AI Growth Copilot**: *"Which videos got the highest engagement and what are viewers asking for in the comments?"* → expand the **Generated SQL + Source Comments** panel.
3. **0:28–0:38:** Flash the **Dagster Asset Lineage Graph**, green `dbt` data-quality tests, and **Polars vs. Pandas** speed/RAM chart.
4. **0:38–0:45:** Show green **GitHub Actions CI** checks + `docker compose up`.

### LinkedIn Post Template
> I built **SocialPulse AI** — an automated Social Media Analytics & AI Growth Platform that tracks YouTube and Bluesky accounts daily, analyzes audience comments with AI, and lets creators chat with their live metrics.
>
> Under the hood, I engineered it as a full end-to-end **Data Engineering + AI + DevOps** platform:
>
> • **Polars Ingestion & Parquet Lakehouse:** Cleaned daily API snapshots & comments into partitioned Parquet files (**X× faster & Y% less memory than pandas** in my benchmark).  
> • **Tested Medallion Warehouse:** Modeled Bronze → Silver → Gold analytics with **dbt Core + DuckDB** (Snowflake-ready) and automated data-quality tests.  
> • **Cost-Aware AI Layer:** Used SHA-256 content hashing so only *new* comments get tagged and embedded into **pgvector**, powering a **Hybrid Text-to-SQL + RAG Copilot** and automated weekly AI digests.  
> • **Production DevOps:** Orchestrated with **Dagster**, containerized via **Docker Compose**, cloud IaC in **Terraform**, and automated CI via **GitHub Actions** + Discord alerts.
>
> Code, architecture diagram, and 1-command local setup on GitHub: `[link]`
>
> Feedback from Data & DevOps engineers is super welcome — what metric or platform would you add next?  
> `#DataEngineering #DevOps #Polars #dbt #Dagster #AI #Terraform #Analytics`

### Resume Bullet Points (Once Completed)
- *Built **SocialPulse AI**, an end-to-end automated social analytics and AI platform (**Polars, DuckDB, dbt, Dagster, pgvector**) ingesting daily YouTube and Bluesky APIs into a partitioned Parquet lakehouse with idempotent backfills and automated `dbt` data-quality testing.*
- *Replaced pandas ingestion with **Polars** lazy transformations, achieving X% faster daily snapshot processing and Y% lower peak memory consumption.*
- *Engineered a Hybrid **Text-to-SQL + RAG** growth copilot and automated comment classification pipeline using SHA-256 content hashing to eliminate redundant LLM and embedding calls.*
- *Containerized and automated deployment, cloud provisioning, and CI/CD using **Docker Compose, Terraform, and GitHub Actions**, with automated Discord alerting for pipeline failures and engagement anomalies.*

---

## 9. Top Interview Questions You'll Be Ready to Nail

1. **"Why Polars instead of pandas?"**  
   → Rust-powered multi-threading, much lower memory usage, Arrow zero-copy integration with DuckDB/Parquet, and lazy query optimization.
2. **"How do you track follower growth over time when social APIs only give *current* numbers?"**  
   → Daily append-only Bronze snapshots partitioned by date (`date=YYYY-MM-DD`), deduplicated in Silver and diffed via SQL window functions (`LAG`) in Gold! *(Huge real-world Data Engineering answer!)*
3. **"Why Hybrid Text-to-SQL + RAG instead of just RAG?"**  
   → Vector search excels at summarizing hundreds of audience comments, while SQL guarantees exact engagement rates, growth deltas, and rankings without LLM math hallucinations.
4. **"How do you stop LLM costs from exploding as comments grow?"**  
   → Polars hashes every comment (`content_hash`) and filters out already-processed comments before hitting the LLM or embedding API—making daily runs strictly incremental.
5. **"How do you prevent bad API data from breaking the dashboard?"**  
   → Strict schema validation in Polars + automated `dbt` schema/freshness tests gated by Dagster and GitHub Actions CI, plus instant Discord failure alerts.
6. **"Could this scale to Snowflake and AWS?"**  
   → Yes—Parquet files map 1:1 from MinIO to AWS S3 (provisioned via Terraform), and `dbt` SQL models swap from DuckDB to Snowflake via a target profile change.
