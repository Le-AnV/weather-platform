# ☁️ Weather Platform

> **Serverless ETL pipeline + interactive web dashboard** — automatically ingests daily weather data from Visual Crossing API, processes it through a three-stage AWS Lambda pipeline, and stores the results in a PostgreSQL star schema for real-time visualisation.

[![Python](https://img.shields.io/badge/Python-3.12-3776AB?style=flat-square&logo=python&logoColor=white)](https://www.python.org/)
[![AWS Lambda](https://img.shields.io/badge/AWS-Lambda-FF9900?style=flat-square&logo=awslambda&logoColor=white)](https://aws.amazon.com/lambda/)
[![AWS S3](https://img.shields.io/badge/AWS-S3-569A31?style=flat-square&logo=amazons3&logoColor=white)](https://aws.amazon.com/s3/)
[![PostgreSQL](https://img.shields.io/badge/PostgreSQL-16-4169E1?style=flat-square&logo=postgresql&logoColor=white)](https://www.postgresql.org/)
[![Flask](https://img.shields.io/badge/Flask-3.x-000000?style=flat-square&logo=flask&logoColor=white)](https://flask.palletsprojects.com/)
[![Docker](https://img.shields.io/badge/Docker-slim--bookworm-2496ED?style=flat-square&logo=docker&logoColor=white)](https://www.docker.com/)
[![License](https://img.shields.io/badge/License-MIT-green?style=flat-square)](LICENSE)

## 📚 Documentation

- [Project Overview & Architecture (Vietnamese)](docs/project-overview.md) — Data scope (25 Vietnam & ASEAN locations), Hybrid Medallion Lakehouse + Data Warehouse architecture, tech stack, and roadmap.
- [Delivery Milestones](docs/milestones/README.md) — Per-phase technical delivery reports and database design records ([Milestone 01: Platform Foundation](docs/milestones/01-platform-foundation.md), [Milestone 02: Ingestion, Data Contracts & Lakehouse](docs/milestones/02-ingestion-lakehouse-backfill.md), [Milestone 03: Airflow Orchestration & dbt Marts](docs/milestones/03-orchestration-and-dbt-marts.md)).
- [Git Branching & Commit Conventions](docs/conventions/git-branching.md) — Branch naming rules, Conventional Commits, and PR workflow.
- [Data Contracts](contracts/README.md) — Medallion boundary contracts (`bronze/`, `silver/`, `gold/`) and schema/quality standards.

---

## 🎯 Problem Statement & Key Features

### The Problem

Obtaining clean, queryable historical weather data for a specific city typically requires either expensive API subscriptions or tedious manual downloads. There is no ready-made pipeline that automates nightly collection, normalization, and storage in a format that's instantly queryable and visualisable.

### What This Project Delivers

- **Automated daily ingestion** — a scheduled Lambda fetches the previous day's 24-hour weather data from [Visual Crossing](https://www.visualcrossing.com/) every night, timezone-aware for Asia/Ho_Chi_Minh.
- **Event-driven, zero-infrastructure ETL** — three decoupled Lambda functions chained via S3 event triggers; no orchestrator, no idle servers, no cost when idle.
- **Clean star schema** — raw JSON is normalized into `dim_location`, `dim_date`, `dim_time`, `fact_weather_daily`, and `fact_weather_hourly` tables, enabling efficient OLAP-style queries.
- **Idempotent upserts** — every load step uses `ON CONFLICT … DO UPDATE`, making the pipeline safe to re-run for the same date without duplicating data.
- **Glassmorphism dashboard** — a Flask/Jinja2 single-page app renders daily summaries with expandable 24-hour breakdowns, served via Gunicorn inside Docker.
- **Partition-aware storage** — processed CSVs are written to `processed/date=YYYY-MM-DD/` on S3, compatible with future Athena or Glue catalogue integrations.

---

## 🏗️ System Architecture & Data Flow

### High-Level Overview

![Architecture](docs/assets/architecture_diagram.png)
### ETL Stage Detail

```mermaid
sequenceDiagram
    participant Scheduler as ⏰ Scheduler
    participant Extract as Lambda Extract
    participant S3 as AWS S3
    participant Transform as Lambda Transform
    participant Load as Lambda Load
    participant DB as PostgreSQL

    Scheduler->>Extract: Invoke (daily)
    Extract->>Extract: Compute yesterday (Asia/Ho_Chi_Minh)
    Extract->>VisualCrossing: GET /city/YYYY-MM-DD?include=hours
    VisualCrossing-->>Extract: Raw JSON (24h data)
    Extract->>S3: PUT raw/YYYY-MM-DD.json

    S3-->>Transform: S3 ObjectCreated event
    Transform->>S3: GET raw/YYYY-MM-DD.json
    Transform->>Transform: parse_weather_json_to_dfs()
    Transform->>Transform: clean_flow()
    Transform->>S3: PUT processed/date=YYYY-MM-DD/metadata.csv
    Transform->>S3: PUT processed/date=YYYY-MM-DD/weather_daily.csv
    Transform->>S3: PUT processed/date=YYYY-MM-DD/weather_hourly.csv

    S3-->>Load: S3 ObjectCreated event (any .csv)
    Load->>Load: Wait for all 3 CSVs present
    Load->>DB: UPSERT dim_location
    Load->>DB: UPSERT dim_date
    Load->>DB: UPSERT dim_time (24 rows)
    Load->>DB: UPSERT fact_weather_daily
    Load->>DB: UPSERT fact_weather_hourly (24 rows)
```

### Database Star Schema
![Database](docs/assets/schema.png)


---

## 🛠️ Tech Stack

| Category | Technology |
|---|---|
| **Language** | Python 3.12 |
| **ETL / Data** | AWS Lambda, Pandas, `psycopg2` (`execute_values`) |
| **Cloud Storage** | AWS S3 (raw + partitioned processed layers) |
| **Database** | PostgreSQL (star schema, upsert-safe DDL) |
| **Web Framework** | Flask 3.x, SQLAlchemy, Jinja2 |
| **Server** | Gunicorn (multi-worker, Docker) |
| **Containerisation** | Docker (`python:3.12-slim-bookworm`) |
| **External API** | Visual Crossing Weather API (metric units, hourly granularity) |
| **Frontend** | Vanilla JS, CSS custom properties, glassmorphism design |
| **Fonts & Icons** | Be Vietnam Pro, Space Grotesk, Weather Icons 2.0, Font Awesome 6 |
| **Time Handling** | `zoneinfo` (Asia/Ho_Chi_Minh), timezone-aware date arithmetic |

---

## 📁 Project Structure

```
weather-platform/
├── src/
│   └── api/
│       ├── __init__.py
│       ├── app.py              # Flask app factory, routes, ICON_MAP
│       ├── config.py           # Env-based Config class (SQLAlchemy URI)
│       ├── routes/
│       │   ├── __init__.py
│       │   └── weather.py      # Extensible route blueprint
│       ├── templates/
│       │   └── index.html      # Single-page dashboard (Jinja2)
│       └── static/
│           ├── css/style.css   # Glassmorphism layout, animations
│           ├── js/app.js       # Accordion expand/collapse for hourly panels
│           └── icons/          # Favicon assets
│
├── infra/
│   └── lambda/
│       ├── extract/
│       │   └── extract.py      # Fetch Visual Crossing API → S3 raw/
│       ├── transform/
│       │   └── transform.py    # S3 raw/ → parse + clean → S3 processed/
│       └── load/
│           └── load.py         # S3 processed/ → PostgreSQL upserts
│
├── app/
│   ├── Dockerfile              # Production image (gunicorn, port 5000)
│   └── api/
│       └── .env                # Runtime secrets (gitignored)
│
├── .gitignore
└── README.md
```

> **Note:** `requirements.txt` files are excluded from version control. See [Getting Started](#️-getting-started) for dependency lists.



---

## 🎨 Dashboard Interface

The Flask web dashboard provides an intuitive glassmorphism interface for visualizing weather data:

### Main Features

- **Clean Overview** — Location header with current weather summary
- **Daily Cards** — Each day displays weather icon, temperature range, humidity, wind, and precipitation
- **Expandable Hourly Data** — Click any daily card to reveal 24-hour breakdown with detailed metrics
- **Responsive Design** — Adapts seamlessly to desktop and mobile viewports
- **Modern Aesthetics** — Be Vietnam Pro typography, smooth animations, and translucent glass effects

### Interface Screenshots
![Website](docs/assets/web_inference.png)




---

## 📊 Data Output

### S3 Layer Structure

```
s3://your-bucket/
├── raw/
│   ├── 2026-08-13.json
│   └── 2026-08-14.json
└── processed/
    ├── date=2026-08-13/
    │   ├── metadata.csv        # Location, timezone, coordinates
    │   ├── weather_daily.csv   # 30+ daily metrics
    │   └── weather_hourly.csv  # 24 rows × 20+ metrics
    └── date=2026-08-14/
        └── ...
```

### Metrics Captured

| Category | Metrics |
|---|---|
| **Temperature** | `temp`, `tempmax`, `tempmin`, `feelslike`, `feelslikemax`, `feelslikemin`, `dew` |
| **Precipitation** | `precip`, `precipprob`, `precipcover`, `snow`, `snowdepth` |
| **Wind** | `windspeed`, `windgust`, `winddir` |
| **Atmosphere** | `humidity`, `pressure`, `cloudcover`, `visibility` |
| **Solar** | `solarradiation`, `solarenergy`, `uvindex`, `severerisk` |
| **Astronomy** | `sunrise`, `sunset`, `moonphase` |

### Dashboard Preview

The web dashboard renders:
- **Daily summary cards** — icon, temperature range, humidity, wind speed, precipitation
- **24-hour breakdown panel** — expandable accordion with per-hour icon, temp, humidity, rain, and wind
- Responsive layout, works on mobile and desktop

---

## 👤 Author

**An Le**
[![GitHub](https://img.shields.io/badge/GitHub-@Le--AnV-181717?style=flat-square&logo=github)](https://github.com/Le-AnV)
[![LinkedIn](https://img.shields.io/badge/LinkedIn-Connect-0A66C2?style=flat-square&logo=linkedin)](https://www.linkedin.com/in/van-an-le-87b267371/)
