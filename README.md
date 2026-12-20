# 💳 E-Wallet Real-Time Data Pipeline

> An end-to-end **streaming data pipeline** for simulated e-wallet transactions enriched with **live Bitcoin prices (IDR)**, from event generation to business dashboards. Built entirely on free tools (**Rp0 / $0**).

![Status](https://img.shields.io/badge/status-in%20progress-yellow)
![Python](https://img.shields.io/badge/Python-3.11-blue)
![Kafka](https://img.shields.io/badge/Kafka-streaming-black)
![Spark](https://img.shields.io/badge/Spark-Structured%20Streaming-orange)
![Airflow](https://img.shields.io/badge/Airflow-orchestration-017CEE)
![dbt](https://img.shields.io/badge/dbt-transformation-FF694B)
![BigQuery](https://img.shields.io/badge/BigQuery-warehouse-4285F4)
![ClickHouse](https://img.shields.io/badge/ClickHouse-OLAP-FFCC01)

---

## 📑 Table of Contents
1. [Overview](#-overview)
2. [Business Questions](#-business-questions)
3. [Architecture](#-architecture)
4. [Tech Stack](#-tech-stack)
5. [Data Sources & Event Schema](#-data-sources--event-schema)
6. [Pipeline Stages](#-pipeline-stages)
7. [Data Model](#-data-model)
8. [Data Quality](#-data-quality)
9. [Logging & Observability](#-logging--observability)
10. [Project Structure](#-project-structure)
11. [Getting Started](#-getting-started)
12. [Cost Breakdown](#-cost-breakdown-rp0)
13. [Design Decisions & Trade-offs](#-design-decisions--trade-offs)
14. [Roadmap](#-roadmap)
15. [Lessons Learned](#-lessons-learned)

---

## 🔎 Overview

Digital wallets process thousands of transactions every minute: top-ups, merchant payments, peer-to-peer transfers and crypto purchases. Business teams need **near real-time** visibility into this activity, and risk teams need to **spot suspicious behaviour quickly**.

This project simulates that environment:

- A **fake e-wallet API** continuously emits realistic transactions.
- A **live BTC/IDR price feed** from Indodax (Indonesian exchange) enriches crypto purchases with real market data.
- Events flow through **Kafka** and **Spark Structured Streaming**, land in a **Parquet data lake**, are loaded into **BigQuery**, modelled with **dbt**, and served to **Looker Studio** and **ClickHouse**.
- Every component is orchestrated, tested and **logged**.

---

## 🎯 Business Questions

| # | Question | Consumer |
|---|---|---|
| 1 | At what hours are transactions busiest? | Operations |
| 2 | Which merchants and categories generate the most revenue? | Business / Partnerships |
| 3 | Which users show possible fraud (more than 5 transfers within 1 minute)? | Risk |
| 4 | What is the transaction success rate per type and city? | Product |
| 5 | How much IDR is spent on BTC, and at what average price? | Finance |

---

## 🏗 Architecture

![Architecture](docs/architecture.png)

<details>
<summary>Detailed data flow (click to expand)</summary>

```mermaid
flowchart LR
    subgraph Generation
        A[Fake E-Wallet API<br/>FastAPI]
        B[Indodax<br/>live BTC/IDR price]
    end

    subgraph Ingestion
        P[Python Producer]
        K[(Kafka<br/>topics: transaksi, harga_btc)]
        S[Spark Structured Streaming<br/>parse, clean, fraud flag]
    end

    subgraph Storage
        L[(Parquet Data Lake<br/>data/lake)]
        BQ[(BigQuery Sandbox)]
    end

    subgraph Transformation
        AF{{Airflow DAG<br/>every 15 min}}
        D[dbt<br/>stg → int → fct/dim]
    end

    subgraph Serving
        LS[Looker Studio<br/>dashboard]
        CH[(ClickHouse<br/>ad-hoc SQL)]
    end

    A --> P
    B --> P
    P --> K --> S --> L
    AF -->|1. load| BQ
    L --> AF
    AF -->|2. run + test| D --> BQ
    AF -->|3. sync marts| CH
    BQ --> LS
```

</details>

**Always running (streaming):** API, producer, Kafka, Spark.
**Scheduled (batch):** Airflow → BigQuery load → dbt → ClickHouse sync.

---

## 🧰 Tech Stack

| Layer | Tool | Why this tool |
|---|---|---|
| Generation | **FastAPI** | Lightweight Python API that streams fake transactions |
| Generation | **Indodax public API** | Free, real BTC/IDR price, no API key, reachable from Indonesia |
| Ingestion | **Apache Kafka** (Docker) | Durable buffer that decouples producers from consumers |
| Ingestion / Transformation | **Spark Structured Streaming** | Parses JSON, cleans data, computes 1-minute fraud windows |
| Storage | **Parquet** | Columnar, compressed, cheap to load into a warehouse |
| Storage | **BigQuery Sandbox** | Free serverless warehouse (10 GiB storage, 1 TiB query/month) |
| Transformation | **dbt** | SQL models with tests, docs and lineage |
| Orchestration | **Apache Airflow** (Docker) | Schedules and monitors batch steps with retries |
| Serving | **Looker Studio** | Free dashboarding, native BigQuery connector |
| Serving | **ClickHouse** (Docker) | Fast OLAP database for business users' ad-hoc SQL |
| Infra | **Docker Compose** | One command to start all services locally |

---

## 📥 Data Sources & Event Schema

### 1. Fake E-Wallet transactions (topic `transaksi`)

| Field | Type | Example | Notes |
|---|---|---|---|
| `trx_id` | STRING | `TRX-a1b2c3d4` | Unique ID |
| `event_time` | TIMESTAMP | `2026-12-20T13:40:05+07:00` | When the transaction happened |
| `user_id` | STRING | `U-0042` | Pool of ~500 users |
| `trx_type` | STRING | `top_up`, `merchant_payment`, `transfer`, `buy_crypto` | |
| `amount_idr` | INT64 | `25000` | Always > 0 |
| `merchant` | STRING | `warung`, `ojol`, `pulsa` | Null unless `merchant_payment` |
| `receiver_id` | STRING | `U-0107` | Null unless `transfer` |
| `city` | STRING | `Jakarta` | |
| `status` | STRING | `success`, `failed` | ~3% fail |

Example event:
```json
{
  "trx_id": "TRX-a1b2c3d4",
  "event_time": "2026-12-20T13:40:05+07:00",
  "user_id": "U-0042",
  "trx_type": "merchant_payment",
  "amount_idr": 25000,
  "merchant": "warung",
  "receiver_id": null,
  "city": "Jakarta",
  "status": "success"
}
```

### 2. Live BTC price (topic `harga_btc`)

| Field | Type | Example |
|---|---|---|
| `event_time` | TIMESTAMP | `2026-12-20T13:40:05Z` |
| `pair` | STRING | `btcidr` |
| `price_idr` | INT64 | `1650000000` |

`buy_crypto` transactions are joined to the latest BTC price to compute `btc_amount`.

---

## 🔄 Pipeline Stages

| # | Stage | Frequency | Input → Output |
|---|---|---|---|
| 1 | API emits transactions | ~1 event/second | — → HTTP stream |
| 2 | Producer publishes events | continuous | API + Indodax → Kafka topics |
| 3 | Spark parses, validates, flags fraud | micro-batch every 1 min | Kafka → `data/lake/*.parquet` |
| 4 | Airflow loads new files | every 15 min | Parquet → BigQuery `raw_*` |
| 5 | dbt builds and tests models | every 15 min (after load) | `raw_*` → `stg_`, `int_`, `fct_`, `dim_` |
| 6 | Airflow syncs marts | every 15 min (after dbt) | BigQuery marts → ClickHouse |
| 7 | Dashboard refresh | on open | BigQuery → Looker Studio |

**Fraud rule (v1):** a user with **more than 5 `transfer` events in a 1-minute tumbling window** is flagged `is_suspicious = true`.

---

## 🗂 Data Model

Naming convention: `raw_` (as loaded) → `stg_` (cleaned 1:1) → `int_` (business logic) → `fct_` / `dim_` (star schema).

```mermaid
erDiagram
    fct_transactions }o--|| dim_users : user_id
    fct_transactions }o--o| dim_merchants : merchant_id
    fct_transactions }o--|| dim_date : date_id
    fct_transactions {
        string trx_id PK
        timestamp event_time
        string user_id FK
        string merchant_id FK
        int date_id FK
        string trx_type
        int amount_idr
        float btc_amount
        string status
        bool is_suspicious
    }
    dim_users {
        string user_id PK
        string home_city
        date first_seen
    }
    dim_merchants {
        string merchant_id PK
        string merchant_name
        string category
    }
    dim_date {
        int date_id PK
        date full_date
        string day_name
        bool is_weekend
    }
```

| Model | Grain | Description |
|---|---|---|
| `stg_transactions` | 1 row per transaction | Typed, deduplicated by `trx_id` |
| `stg_btc_prices` | 1 row per price tick | Typed BTC price |
| `int_transactions_enriched` | 1 row per transaction | Adds BTC price, fraud flag |
| `fct_transactions` | 1 row per transaction | Main fact table |
| `dim_users`, `dim_merchants`, `dim_date` | 1 row per entity | Dimensions |
| `mart_hourly_summary` | 1 row per hour | Pre-aggregated for dashboard |

---

## ✅ Data Quality

| Check | Where | Rule |
|---|---|---|
| Schema validation | Spark | Malformed JSON goes to `data/lake/_quarantine/` |
| Uniqueness | dbt test | `trx_id` is unique and not null |
| Accepted values | dbt test | `trx_type`, `status` within allowed lists |
| Range | dbt test | `amount_idr > 0` |
| Relationships | dbt test | Every `user_id` in fact exists in `dim_users` |
| Freshness | dbt source freshness | Warn if newest data is older than 30 min |

---

## 📝 Logging & Observability

Every component logs **to the console and to `logs/`**, so every run and every error can be traced.

| Component | Log file | What is logged |
|---|---|---|
| API | `logs/api.log` | Events generated, errors |
| Producer | `logs/producer.log` | Messages sent per topic, Kafka connection errors, retries |
| Spark | `logs/spark.log` | Rows per micro-batch, rejected rows, batch duration |
| Airflow | Airflow UI + `logs/airflow/` | Task status, retries, failures |
| dbt | `logs/dbt.log` | Models built, test results |

Standard log format:
```
2026-12-20 13:40:05 | INFO  | producer | sent 60 events to topic=transaksi
2026-12-20 13:40:06 | ERROR | producer | kafka unavailable, retry 1/3
```

---

## 📁 Project Structure

```
ewallet-streaming-de/
├── api/                # FastAPI fake e-wallet generator
├── producer/           # Publishes API + Indodax events to Kafka
├── spark_jobs/         # Spark Structured Streaming jobs
├── dags/               # Airflow DAGs
├── dbt/                # dbt project (models, tests, docs)
├── clickhouse/         # ClickHouse table definitions
├── data/
│   └── lake/           # Parquet output (git-ignored)
├── logs/               # Log files (git-ignored)
├── docs/               # Architecture images, dashboard screenshots
├── docker-compose.yml
├── .env.example        # Template for secrets (real .env is git-ignored)
└── README.md
```

---

## 🚀 Getting Started

> ⚠️ Work in progress: commands below will be finalised as each phase is completed.

### Prerequisites
- macOS / Linux, 16 GB RAM recommended
- Docker Desktop
- Python 3.11+
- Java 17 (for Spark)
- Google account with BigQuery Sandbox enabled (no credit card)

### Setup
```bash
git clone https://github.com/<your-username>/ewallet-streaming-de.git
cd ewallet-streaming-de
cp .env.example .env          # fill in your GCP project id
docker compose up -d          # Kafka, Airflow, ClickHouse
python api/main.py            # start the fake e-wallet API
python producer/producer.py   # start sending events to Kafka
python spark_jobs/stream.py   # start Spark streaming
```
Open Airflow at `http://localhost:8080` and enable the DAG.

---

## 💰 Cost Breakdown: Rp0

| Component | Option used | Cost | Free-tier limit |
|---|---|---|---|
| Kafka, Spark, Airflow, ClickHouse | Self-hosted in Docker | Rp0 | Limited by laptop RAM |
| BigQuery | Sandbox (no billing account) | Rp0 | 10 GiB storage, 1 TiB query/month, tables expire after 60 days |
| Indodax price feed | Public REST API | Rp0 | No key required |
| Looker Studio | Free | Rp0 | — |
| GitHub | Public repo | Rp0 | — |

At ~1 event/second (~86k rows/day, roughly 10-20 MB/day), the 10 GiB storage limit lasts many months.

---

## ⚖️ Design Decisions & Trade-offs

| Decision | Reason | Trade-off |
|---|---|---|
| Spark writes Parquet, Airflow loads to BigQuery | BigQuery Sandbox **does not allow streaming inserts** | Warehouse is near real-time (~15 min), not real-time |
| dbt models materialised as `table` (full rebuild) | BigQuery Sandbox **does not allow DML** (`MERGE`, `UPDATE`) | Rebuild cost grows with data; fine at this size |
| Indodax instead of Coinbase for BTC price | Coinbase is blocked by Indonesian ISPs; Indodax also gives price in IDR directly | Polling REST every few seconds instead of a push WebSocket |
| ClickHouse self-hosted instead of ClickHouse Cloud | Cloud is only a 30-day trial | Only reachable on the local machine |
| Kafka between API and Spark | Decouples producer and consumer; no data loss if Spark restarts | One more service to run |
| Services started in groups | 16 GB RAM cannot comfortably run everything at once | Slightly more manual steps |

---

## 🗺 Roadmap

- [ ] **Phase 0** — Repo, README, `.gitignore`, logging setup
- [ ] **Phase 1** — Fake e-wallet API (FastAPI) + Indodax price client
- [ ] **Phase 2** — Kafka in Docker + Python producer
- [ ] **Phase 3** — Spark Structured Streaming → Parquet lake + fraud flag
- [ ] **Phase 4** — Airflow DAG: load to BigQuery
- [ ] **Phase 5** — dbt models + tests
- [ ] **Phase 6** — ClickHouse sync + Looker Studio dashboard
- [ ] **Phase 7** — Polish: screenshots, docs, CI checks

---

## 💡 Lessons Learned

_To be filled in as the project progresses._

---

## 👤 Author

**<Your Name>** — Aspiring Analytics / Data Engineer
[LinkedIn](https://linkedin.com/in/<your-profile>) · [GitHub](https://github.com/<your-username>)
