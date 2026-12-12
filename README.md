# Thailand Weather ETL Pipeline (`thailand-weather-etl`)

[![Python tests](https://github.com/DomeGitHub101/thailand-weather-etl/actions/workflows/tests.yml/badge.svg)](https://github.com/DomeGitHub101/thailand-weather-etl/actions/workflows/tests.yml)

A containerized, end-to-end ETL data pipeline for historical Thailand weather analysis. It collects hourly weather observations across **five major Thai cities** from the **Open-Meteo Historical Weather API** (ERA5 reanalysis), transforms and validates every record in Python, upserts them idempotently into a dedicated **PostgreSQL 16** warehouse, orchestrates daily runs with **Apache Airflow 3.3.1**, and produces daily temperature and precipitation summaries via SQL.

---

## Problem Statement

Historical weather reanalysis APIs like Open-Meteo (ERA5) publish data with a multi-day lag and return parallel hourly JSON arrays with timezone-naive timestamps. Without strict engineering controls, retries or date-range backfills can easily introduce duplicate hours, silent gaps, misaligned timezones, or out-of-range sensor values into analytical tables.

`thailand-weather-etl` solves this with a reproducible, analytics-ready ETL pipeline featuring:
- **Deterministic windowing & backfill support**: Scheduled daily at `08:00 Asia/Bangkok` with an automatic 7-day lag anchored to `data_interval_end`, plus parameterized `start_date`/`end_date` runs (1–7 days) for explicit historical backfills.
- **Per-city idempotent ETL**: Parallel city pipelines (`extract` → `transform` → `load` → `validate`) using PostgreSQL `INSERT ... ON CONFLICT DO UPDATE` so reruns safely refresh existing records without duplicates.
- **Multi-layer data quality gates & CI**: Combines pre-load Python validation, PostgreSQL `CHECK` constraints, a post-load hourly-coverage verification task, `pytest` unit tests (11 cases), and **GitHub Actions CI**.
- **Isolated containerized architecture**: Runs **Apache Airflow 3.3.1** (with its own metadata DB) alongside a separate **PostgreSQL 16** `warehouse` service on Docker Compose.

---

## Architecture

```mermaid
flowchart LR
    API["Open-Meteo Historical Weather API (ERA5)"] -->|"daily (0 8 * * * Asia/Bangkok)"| Win
    subgraph Airflow["Apache Airflow 3.3.1 (weather_pipeline DAG)"]
        Win["0. resolve_window"] --> Ext["1. extract_&lt;city&gt;"] --> Trn["2. transform_&lt;city&gt;"] --> Ld["3. load_&lt;city&gt;"] --> Val["4. validate_&lt;city&gt;"]
    end
    Ld -->|"idempotent UPSERT"| WH["Postgres 16: warehouse (weather_hourly)"]
    WH -->|"hourly coverage check"| Val
    WH -->|"Asia/Bangkok daily rollup"| SQL["Daily SQL Analysis (sql/analytics.sql)"]
```

### Cities Covered

| City Code | City | Latitude | Longitude |
| :--- | :--- | ---: | ---: |
| `bangkok` | Bangkok | `13.7563` | `100.5018` |
| `chiang_mai` | Chiang Mai | `18.7883` | `98.9853` |
| `khon_kaen` | Khon Kaen | `16.4322` | `102.8236` |
| `phuket` | Phuket | `7.8804` | `98.3923` |
| `hat_yai` | Hat Yai | `7.0084` | `100.4747` |

### DAG Tasks (`weather_pipeline`)

| Task | Responsibility |
| :--- | :--- |
| `resolve_window` | Resolves the inclusive 1–7 day date range from DAG params (`start_date`, `end_date`) or automatically selects a single day 7 days prior to `data_interval_end` in `Asia/Bangkok`. |
| `extract_<city>` | Queries the Open-Meteo Historical Weather API for hourly `temperature_2m`, `relative_humidity_2m`, and `precipitation` for each city's coordinates. |
| `transform_<city>` | Validates array lengths, rejects nulls, duplicates, invalid humidity (`0–100%`), and negative precipitation, attaches `+07:00` (`Asia/Bangkok`) timezone offsets, and checks expected hourly counts (`days × 24`). |
| `load_<city>` | Executes batched `INSERT ... ON CONFLICT (city_code, observed_at) DO UPDATE` upserts into `weather_hourly` via `psycopg` 3. |
| `validate_<city>` | Queries `weather_hourly` after loading to verify exact row count, unbroken hour-by-hour timestamp coverage, and non-null valid ranges. |

---

## Data Model

```mermaid
erDiagram
    WEATHER_HOURLY {
        text city_code PK
        timestamptz observed_at PK
        double_precision temperature_c
        double_precision relative_humidity_pct
        double_precision precipitation_mm
        timestamptz loaded_at
    }

    DAILY_WEATHER_SUMMARY {
        text city_code
        date weather_date
        bigint hourly_records
        numeric avg_temperature_c
        double_precision max_temperature_c
        double_precision min_temperature_c
        numeric total_precipitation_mm
    }

    WEATHER_HOURLY ||--o{ DAILY_WEATHER_SUMMARY : "aggregates daily (Asia/Bangkok)"
```

### Table Grain & Constraints
- **`weather_hourly`** (`sql/001_create_tables.sql`): One row per `(city_code, observed_at)` with `PRIMARY KEY (city_code, observed_at)`, `CHECK (relative_humidity_pct BETWEEN 0 AND 100)`, and `CHECK (precipitation_mm >= 0)`.
- **Daily Analysis** (`sql/analytics.sql`): Aggregates `weather_hourly` by `(city_code, (observed_at AT TIME ZONE 'Asia/Bangkok')::date)` to report daily average/min/max temperature, total precipitation, and hourly record count.

### Example Queries

```sql
-- Verify complete hourly coverage for a 7-day run (expected: 168 rows per city, 840 total)
SELECT city_code, COUNT(*) AS hourly_records
FROM weather_hourly
WHERE observed_at >= TIMESTAMPTZ '2025-01-01 00:00:00+07'
  AND observed_at <  TIMESTAMPTZ '2025-01-08 00:00:00+07'
GROUP BY city_code
ORDER BY city_code;

-- Daily weather summary grouped in Asia/Bangkok (from sql/analytics.sql)
SELECT
    city_code,
    (observed_at AT TIME ZONE 'Asia/Bangkok')::date AS weather_date,
    COUNT(*) AS hourly_records,
    ROUND(AVG(temperature_c)::numeric, 2) AS avg_temperature_c,
    MAX(temperature_c) AS max_temperature_c,
    MIN(temperature_c) AS min_temperature_c,
    ROUND(SUM(precipitation_mm)::numeric, 2) AS total_precipitation_mm
FROM weather_hourly
GROUP BY city_code, (observed_at AT TIME ZONE 'Asia/Bangkok')::date
ORDER BY city_code, weather_date;
```

---

## Quickstart

### Requirements
- Git
- Python 3.12+ (for local unit tests & Fernet key generation)
- Docker Desktop (Linux containers) & Docker Compose

### 1. Prepare Environment (Windows PowerShell)

```powershell
git clone https://github.com/DomeGitHub101/thailand-weather-etl.git
cd thailand-weather-etl

New-Item -ItemType Directory -Force -Path dags,logs,plugins,config,data,sql
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements-dev.txt
Copy-Item .env.example .env
```

Edit `.env` to set `WAREHOUSE_PASSWORD`, then generate and paste a persistent `FERNET_KEY`:

```powershell
.\.venv\Scripts\python.exe -c "from cryptography.fernet import Fernet; print(Fernet.generate_key().decode())"
```

### 2. Build, Initialize & Start Services

```powershell
# Build the shared custom Airflow image once to avoid concurrent tag writes
docker compose -f docker-compose.yaml -f compose.warehouse.yaml build airflow-worker

# Start the PostgreSQL 16 warehouse and initialize the weather_hourly schema
docker compose -f docker-compose.yaml -f compose.warehouse.yaml up -d warehouse
docker compose -f docker-compose.yaml -f compose.warehouse.yaml ps warehouse
docker compose -f docker-compose.yaml -f compose.warehouse.yaml exec warehouse psql -U weather -d weather -v ON_ERROR_STOP=1 -f /sql/001_create_tables.sql

# Initialize Airflow metadata DB and start all services
docker compose -f docker-compose.yaml -f compose.warehouse.yaml up --no-build airflow-init
docker compose -f docker-compose.yaml -f compose.warehouse.yaml up -d --no-build
```

- **Airflow UI**: `http://localhost:8080` (default login: `airflow` / `airflow`).
- **PostgreSQL Warehouse**: `localhost:5433` (database / user: `weather`, password from `.env`).

### 3. Trigger the Pipeline & Run Daily Analysis

Enable the `weather_pipeline` DAG and trigger a manual backfill run (1–7 inclusive days):

```json
{
  "start_date": "2025-01-01",
  "end_date": "2025-01-07"
}
```

Leave both parameters `null` to run in automatic mode (1 day, 7 days before `data_interval_end`).

Run the daily summary query against the warehouse:

```powershell
docker compose -f docker-compose.yaml -f compose.warehouse.yaml exec warehouse psql -U weather -d weather -f /sql/analytics.sql
```

Stop all services while keeping warehouse volumes intact (add `-v` only if you want to wipe data):

```powershell
docker compose -f docker-compose.yaml -f compose.warehouse.yaml down
```

---

## Project Structure

```text
thailand-weather-etl/
├── .github/workflows/tests.yml        # GitHub Actions CI (pytest on Python 3.12)
├── dags/
│   ├── weather_pipeline.py            # Main Airflow 3.3.1 TaskFlow DAG (5 cities × 4 tasks)
│   ├── hello_weather.py               # Introductory test DAG
│   ├── run_local.py                   # Standalone local ETL runner (also saves raw JSON)
│   └── weather_etl/
│       ├── extract.py                 # Open-Meteo Historical Weather API client
│       ├── transform.py               # Timezone normalization, schema & range validation
│       └── load.py                    # Idempotent psycopg 3 batch UPSERT loader
├── docs/images/                       # README screenshots (Airflow, SQL output, CI)
├── sql/
│   ├── 001_create_tables.sql          # weather_hourly DDL with PK and CHECK constraints
│   └── analytics.sql                  # Daily temperature & precipitation aggregation query
├── tests/
│   └── test_transform.py              # 11 pytest unit tests for transformation & validation
├── Dockerfile                         # Custom Airflow image with project dependencies
├── docker-compose.yaml                # Apache Airflow 3.3.1 stack & metadata database
├── compose.warehouse.yaml             # Dedicated PostgreSQL 16 weather warehouse service
├── requirements-airflow.txt           # Runtime dependencies baked into the Airflow image
├── requirements-dev.txt               # Local development & testing dependencies
├── pytest.ini                         # pytest configuration
└── .env.example                       # Environment variable template
```

---

## Data Quality & Testing

Quality is enforced at transformation time, database write time, post-load verification, and CI:

- **`pytest` (`tests/test_transform.py`)**: 11 unit tests covering weather value preservation, Bangkok-to-UTC timestamp conversion, mismatched hourly array lengths, missing (`None`) values, invalid humidity (`<0` or `>100`), negative precipitation, duplicate timestamps, and empty API payloads.
- **Database Constraints (`sql/001_create_tables.sql`)**: Enforces uniqueness via `PRIMARY KEY (city_code, observed_at)` and domain bounds via `CHECK` constraints.
- **Post-Load `validate_<city>` Task**: Queries PostgreSQL after each load to confirm exact expected record counts (`days × 24`), complete hour-by-hour timestamp alignment, and valid non-null values.
- **GitHub Actions CI (`.github/workflows/tests.yml`)**: Automatically runs `python -m pytest -q` on Python 3.12 on every push and pull request. *(Unit tests validate transformation logic and do not call live APIs, Airflow, or PostgreSQL.)*

```powershell
.\.venv\Scripts\python.exe -m pytest -q
```

---

## Known Data Quirks & Design Decisions

- **7-day lag for ERA5 reanalysis data**: Open-Meteo's historical ERA5 dataset is reanalysis data (not direct station observations) and requires a few days to finalize. Automatic runs target `data_interval_end - 7 days` in `Asia/Bangkok` so retries always resolve the exact same calendar day.
- **Separate `warehouse` database**: Weather data lives in its own PostgreSQL 16 service (`compose.warehouse.yaml` on port `5433`) rather than sharing Airflow's internal metadata database.
- **Timezone normalization**: Open-Meteo may return `Asia/Bangkok` timestamps without an explicit offset. `transform.py` attaches `+07:00` before storing into `TIMESTAMPTZ`, and `sql/analytics.sql` explicitly groups daily rollups in `Asia/Bangkok`.
- **XCom payload cap (`1–7` days) & `catchup=False`**: This learning version passes per-city payloads through Airflow XCom and caps each run at 7 days (`168` hourly rows per city) to keep XCom lightweight. Missed dates are backfilled explicitly via DAG params.
- **Raw data archiving**: The standalone local runner (`dags/run_local.py`) writes raw JSON files locally, whereas the Airflow DAG currently passes API responses through XCom without an external raw-file landing zone.

---

## Screenshots

### Successful Airflow Pipeline Run (`weather_pipeline`)
All 5 city branches (`extract` → `transform` → `load` → `validate`) completing cleanly after `resolve_window`:

![Airflow pipeline](docs/images/airflow-pipeline.png)

### Daily Weather Summary (`sql/analytics.sql`)
Daily average, min, and max temperature alongside total precipitation and verified 24-hour record counts per city:

![Daily summary](docs/images/daily-summary.png)

### Automated Tests (`GitHub Actions`)
CI workflow executing the `pytest` transformation suite automatically on push and pull request:

![GitHub Actions](docs/images/github-actions.png)

---

## Roadmap

- [x] Daily scheduled 5-city ETL pipeline with idempotent PostgreSQL UPSERTs (`dags/weather_pipeline.py`)
- [x] Post-load hourly coverage validation & 11 `pytest` unit tests on GitHub Actions CI
- [ ] Database integration tests in CI covering UPSERT idempotency and transaction rollback
- [ ] Persist raw API payloads to object/file storage outside Airflow XCom
- [ ] Failure alerting (LINE / Discord / email) on DAG or validation errors
- [ ] Interactive dashboard for multi-city weather trends

---

## Data Source

- Historical weather data provided by the [Open-Meteo Historical Weather API](https://open-meteo.com/en/docs/historical-weather-api) using the **ERA5** reanalysis model.
- Each city is represented by a single coordinate pair. Data-source terms and attribution requirements apply separately from this repository's code license.

---

## สรุปโปรเจกต์ภาษาไทย

**`thailand-weather-etl`** คือโปรเจกต์ Data Engineering แบบ **ETL Data Pipeline** รายวันสำหรับเก็บและวิเคราะห์ข้อมูลสภาพอากาศรายชั่วโมงของ **5 เมืองหลักในประเทศไทย** (กรุงเทพฯ, เชียงใหม่, ขอนแก่น, ภูเก็ต, หาดใหญ่) จาก **Open-Meteo Historical Weather API (ERA5)** โดยมีองค์ประกอบหลักดังนี้:

- **Ingestion & Orchestration (`dags/`, `docker-compose.yaml`):** ใช้ **Apache Airflow 3.3.1** รัน DAG `weather_pipeline` ทุกวันเวลา `08:00 น. (Asia/Bangkok)` โดยแบ่งการทำงานขนานกันรายเมือง (`resolve_window` → `extract` → `transform` → `load` → `validate`) รองรับทั้งโหมดอัตโนมัติ (ย้อนหลัง 7 วันตาม lag ของข้อมูล ERA5) และการรันย้อนหลังแบบกำหนดช่วงวันที่ 1–7 วัน
- **Data Warehouse & Analytics (`compose.warehouse.yaml`, `sql/`):** แยกฐานข้อมูล **PostgreSQL 16** (`warehouse`) ออกจาก Metadata DB ของ Airflow เก็บข้อมูลลงตาราง `weather_hourly` แบบ Idempotent UPSERT (`ON CONFLICT DO UPDATE`) เพื่อป้องกันข้อมูลซ้ำเวลา rerun พร้อมสคริปต์ `sql/analytics.sql` สำหรับสรุปอุณหภูมิเฉลี่ย/สูงสุด/ต่ำสุด และปริมาณฝนรวมรายวันตามเขตเวลาไทย
- **Data Quality & CI (`tests/`, `.github/workflows/tests.yml`):** ตรวจสอบคุณภาพข้อมูลครบหลายชั้น ตั้งแต่การตรวจความสมบูรณ์ของ array, ค่าว่าง, เวลาซ้ำ และช่วงค่าความชื้น/ปริมาณฝนใน Python, `CHECK` constraints ใน PostgreSQL, Task `validate_<city>` ที่เช็กจำนวนชั่วโมงครบ 24 ชม./วันหลังโหลดจริง ไปจนถึง Unit Test 11 เคสด้วย `pytest` ที่รันอัตโนมัติผ่าน **GitHub Actions**
- **Reproducible Local Setup (`Dockerfile`, `dags/run_local.py`):** รันทั้งระบบได้ผ่าน Docker Compose พร้อมสคริปต์รันแบบ local ที่ช่วยทดสอบและบันทึกไฟล์ Raw JSON ได้สะดวก
