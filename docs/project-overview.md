# Tổng quan Dự án — Weather & Air Quality Data Platform (Vietnam & ASEAN)

> **Tài liệu kiến trúc & định hướng kỹ thuật** cho hệ thống **Weather Platform v2** — nền tảng kỹ thuật dữ liệu mã nguồn mở hiện đại (Modern Open-Source Data Stack) thu thập, chuẩn hóa, kiểm định chất lượng và phân tích dữ liệu Thời tiết & Chất lượng không khí cho Việt Nam và khu vực ASEAN.

---

## Mục lục

1. [Tổng quan & Mục tiêu dự án](#1-tổng-quan--mục-tiêu-dự-án)
2. [Phạm vi dữ liệu (Data Scope — 3 chiều)](#2-phạm-vi-dữ-liệu-data-scope--3-chiều)
3. [Kiến trúc hệ thống & Chiến lược lưu trữ (Lake vs. Warehouse vs. Lakehouse)](#3-kiến-trúc-hệ-thống--chiến-lược-lưu-trữ-lake-vs-warehouse-vs-lakehouse)
4. [Bộ công cụ & Công nghệ (Tech Stack)](#4-bộ-công-cụ--công-nghệ-tech-stack)
5. [Pipeline dữ liệu End-to-End](#5-pipeline-dữ-liệu-end-to-end)
6. [Chi tiết lộ trình triển khai các Giai đoạn (Roadmap Details)](#6-chi-tiết-lộ-trình-triển-khai-các-giai-đoạn-roadmap-details)
7. [Cấu trúc thư mục chuẩn dự án](#7-cấu-trúc-thư-mục-chuẩn-dự-án)
8. [Định hướng Data Contracts & Quy ước phát triển](#8-định-hướng-data-contracts--quy-ước-phát-triển)

---

## 1. Tổng quan & Mục tiêu dự án

### 1.1 Bối cảnh tiến hóa

Phiên bản đầu tiên của `weather-platform` (v1) là một pipeline serverless đơn nguồn sử dụng 3 hàm AWS Lambda (`extract` → `transform` → `load`, hiện được lưu trữ tham chiếu tại `infra/legacy-aws-lambda/`) đọc dữ liệu từ Visual Crossing cho một địa điểm duy nhất và hiển thị trên Flask UI.

Phiên bản hiện tại (**Weather Platform v2**) tái kiến trúc toàn diện dự án thành một **nền tảng dữ liệu đầu-cuối (End-to-End Data Platform)** theo chuẩn **Modern Open-Source Data Stack**, đáp ứng đồng thời hai mục tiêu nghề nghiệp và kỹ thuật:

- **Trọng tâm Data Engineering (chính)**: thiết kế kiến trúc lưu trữ Medallion (Bronze/Silver/Quarantine + Analytical Warehouse), xây dựng ingestion đa nguồn có khả năng retry/rate-limit, kiểm định Data Contracts & cách ly dữ liệu lỗi (Quarantine), điều phối pipeline bằng Apache Airflow, đảm bảo idempotency, hỗ trợ backfill lịch sử nhiều năm và theo dõi vận hành (Observability).
- **Mở rộng Analytics Engineering (nhẹ)**: chuẩn hóa mô hình dữ liệu dạng **Kimball Star Schema** và các **Analytical Data Marts** bằng `dbt-core` kết hợp `astronomer-cosmos`, quản lý biến động chiều dữ liệu bằng **SCD Type 2 snapshots**, kiểm thử chất lượng dữ liệu tự động và phục vụ trực tiếp cho BI Dashboard & REST API.

### 1.2 Khả năng chạy Local 100% và Portable lên Cloud

Toàn bộ nền tảng được thiết kế theo nguyên lý **Cloud-Agnostic & Infrastructure-as-Code** để chạy mượt mà trên máy cá nhân qua Docker Compose (`0 USD` chi phí vận hành) nhưng sẵn sàng chuyển dịch lên Cloud (AWS / GCP) mà gần như không phải viết lại business logic:

| Thành phần Local | Tương đương trên AWS Cloud | Cơ chế chuyển đổi (Zero-Code Rewrite) |
|---|---|---|
| **MinIO** (S3-compatible, cổng `9000`) | **Amazon S3** | Chỉ cần bỏ trống `S3_ENDPOINT_URL` trong `.env`; `ObjectStorageClient` (`boto3`) tự động trỏ về AWS S3 cùng vùng `S3_REGION`. |
| **PostgreSQL 16** (Docker container, cổng `5432`) | **Amazon RDS for PostgreSQL** / Aurora | Thay đổi biến môi trường `POSTGRES_HOST`, `POSTGRES_USER`, `POSTGRES_PASSWORD`. |
| **Apache Airflow 3.0.6** (`LocalExecutor`, `api-server`, `dag-processor`) | **Amazon MWAA** / Airflow trên EKS | Giữ nguyên cấu trúc thư mục `orchestration/airflow/dags/` và package `weather_platform`. |
| **Docker Compose** | **ECS / EKS / Terraform** | Các Dockerfile cho Airflow và API đã tách chuẩn hóa trong `infra/docker/`. |

---

## 2. Phạm vi dữ liệu (Data Scope — 3 chiều)

Phạm vi dữ liệu được thiết kế cân bằng theo **3 chiều** để tạo ra độ sâu kỹ thuật thực tế (đa nguồn, đa múi giờ, chuỗi thời gian nhiều năm, đối chiếu dự báo vs thực tế) trong khi vẫn nằm gọn trong giới hạn tài nguyên máy phát triển cá nhân.

### 2.1 Chiều địa lý — 25 địa điểm (20 Việt Nam + 5 thủ đô ASEAN)

Danh mục địa lý được quản lý tập trung bằng file cấu hình [config/locations.yaml](../config/locations.yaml) và kiểm định chặt bằng Pydantic v2 (`LocationCatalog` trong `src/weather_platform/locations.py`, đảm bảo slug kebab-case duy nhất, mã quốc gia ISO 3166-1 và IANA timezone hợp lệ):

- **20 thành phố trọng điểm Việt Nam** (đều thuộc múi giờ `Asia/Ho_Chi_Minh`, `UTC+7`), phủ đủ **8 vùng sinh thái – địa lý** (Bắc – Trung – Tây Nguyên – Nam – hải đảo):

| Vùng địa lý | Số lượng | Thành phố (`slug`) | Đới khí hậu đặc trưng |
|---|---:|---|---|
| Đồng bằng sông Hồng | 2 | Hà Nội (`hanoi`, thủ đô), Hải Phòng (`hai-phong`) | Cận nhiệt đới ẩm (`Humid Subtropical`) |
| Đông Bắc Bộ | 2 | Hạ Long (`ha-long`), Thái Nguyên (`thai-nguyen`) | Cận nhiệt đới ẩm (`Humid Subtropical`) |
| Tây Bắc Bộ | 1 | Sa Pa (`sa-pa`) | Cận nhiệt đới núi cao (`Subtropical Highland`) |
| Bắc Trung Bộ | 3 | Huế (`hue`), Vinh (`vinh`), Thanh Hóa (`thanh-hoa`) | Nhiệt đới gió mùa / Cận nhiệt đới ẩm |
| Duyên hải Nam Trung Bộ | 4 | Đà Nẵng (`da-nang`), Nha Trang (`nha-trang`), Quy Nhơn (`quy-nhon`), Phan Thiết (`phan-thiet`) | Nhiệt đới gió mùa / Savanna |
| Tây Nguyên | 3 | Đà Lạt (`da-lat`), Buôn Ma Thuột (`buon-ma-thuot`), Pleiku (`pleiku`) | Núi cao / Nhiệt đới Savanna |
| Đông Nam Bộ | 2 | TP. Hồ Chí Minh (`ho-chi-minh`), Vũng Tàu (`vung-tau`) | Nhiệt đới Savanna (`Tropical Savanna`) |
| Đồng bằng sông Cửu Long & Hải đảo | 3 | Cần Thơ (`can-tho`), Phú Quốc (`phu-quoc` — hải đảo), Rạch Giá (`rach-gia`) | Nhiệt đới gió mùa / Savanna |

- **5 thủ đô khu vực ASEAN** — kiểm thử bài toán **đa múi giờ (`UTC+7` & `UTC+8`)**, đa đới khí hậu xích đạo và **bán cầu Nam** (Jakarta có vĩ độ `-6.2088`):

| Thủ đô (`slug`) | Quốc gia (`ISO-2`) | Múi giờ IANA | Độ lệch UTC | Đới khí hậu |
|---|---|---|---|---|
| Bangkok (`bangkok`) | Thailand (`TH`) | `Asia/Bangkok` | `UTC+7` | Tropical Savanna |
| Jakarta (`jakarta`) | Indonesia (`ID`) | `Asia/Jakarta` | `UTC+7` | Tropical Monsoon (Bán cầu Nam) |
| Singapore (`singapore`) | Singapore (`SG`) | `Asia/Singapore` | `UTC+8` | Tropical Rainforest |
| Kuala Lumpur (`kuala-lumpur`) | Malaysia (`MY`) | `Asia/Kuala_Lumpur` | `UTC+8` | Tropical Rainforest |
| Manila (`manila`) | Philippines (`PH`) | `Asia/Manila` | `UTC+8` | Tropical Monsoon |

### 2.2 Chiều nguồn dữ liệu & Domain

Hệ thống tích hợp **3 nhóm nguồn dữ liệu** đã được khai báo sẵn trong cấu hình `ExternalAPISettings` (`src/weather_platform/config.py`):

| Nguồn dữ liệu | Endpoint mặc định | Domain & Chỉ số chính | Vai trò trong nền tảng |
|---|---|---|---|
| **Open-Meteo Weather (Historical Archive)** | `https://archive-api.open-meteo.com/v1/archive` | Thời tiết thực đo theo ngày & theo giờ: nhiệt độ (`temp`, `tempmax`, `tempmin`), cảm nhận (`feelslike`), điểm sương (`dew`), độ ẩm, lượng mưa (`precip`, `rain`), gió (`windspeed`, `windgust`, `winddir`), áp suất, mây, bức xạ mặt trời, bình minh/hoàng hôn, WMO `weather_code`. | Nguồn chính miễn phí, ổn định cho backfill 2 năm và cập nhật hằng ngày. |
| **Open-Meteo Weather (7-day Forecast)** | `https://api.open-meteo.com/v1/forecast` | Dự báo theo giờ trong 7 ngày tới kèm ngày phát hành (`forecast_issued_date`) và độ trễ dự báo (`lead_hours`: 1h → 168h). | Lưu snapshot dự báo hằng ngày để đối chiếu với thực đo (tính sai số dự báo MAE/RMSE). |
| **Open-Meteo Air Quality** | `https://air-quality-api.open-meteo.com/v1/air-quality` | Chất lượng không khí & UV theo giờ: `pm2_5`, `pm10`, `us_aqi`, `european_aqi`, `carbon_monoxide` (CO), `nitrogen_dioxide` (NO2), `sulphur_dioxide` (SO2), `ozone` (O3), `uv_index`. | Mở rộng bài toán liên ngành: phân tích tương quan Thời tiết – Ô nhiễm không khí & cảnh báo sức khỏe. |
| **Visual Crossing (Optional)** | `https://weather.visualcrossing.com/.../timeline` | Timeline thời tiết lịch sử theo ngày/giờ (kích hoạt khi cấu hình `VISUALCROSSING_API_KEY`). | Đối chiếu chéo đa nguồn (Cross-Source Reconciliation) và tương thích ngược với pipeline v1. |

### 2.3 Chiều thời gian & Ước tính khối lượng dữ liệu

- **Lịch sử (Backfill 2 năm = 730 ngày)** cho 25 địa điểm + **cập nhật tăng trưởng hằng ngày (Daily Incremental)**:

| Tập dữ liệu (`Dataset`) | Công thức ước tính | Khối lượng khởi tạo (Backfill 2 năm) | Tăng trưởng mỗi ngày |
|---|---|---:|---:|
| `weather_daily` (Open-Meteo) | 25 địa điểm × 730 ngày | **~18,250 dòng** (~18.2K) | +25 dòng/ngày |
| `weather_hourly` (Open-Meteo) | 25 địa điểm × 730 ngày × 24 giờ | **~438,000 dòng** (~438K) | +600 dòng/ngày |
| `air_quality_hourly` (Open-Meteo AQ) | 25 địa điểm × 730 ngày × 24 giờ | **~438,000 dòng** (~438K) | +600 dòng/ngày |
| `weather_forecast_hourly` (7-day snapshots) | 25 địa điểm × 168 giờ/lần chụp | **~4,200 dòng/snapshot** (~126K/tháng) | +4,200 dòng/ngày |
| **Tổng cộng ban đầu** | Backfill + các đợt snapshot dự báo đầu tiên | **~900K – 1M+ dòng** | **~5,425 dòng/ngày** |

- **Dung lượng lưu trữ ước tính**:
  - Tầng `bronze` (`.json.gz` nén gzip): ~80–150 MB cho toàn bộ backfill 2 năm.
  - Tầng `silver` (**Apache Parquet nén Snappy**): **~40–80 MB** — kích thước lý tưởng để truy vấn tức thì bằng Polars/DuckDB trên máy cá nhân mà vẫn thể hiện đầy đủ kỹ thuật phân vùng (partition pruning), nén cột và tối ưu I/O.

---

## 3. Kiến trúc hệ thống & Chiến lược lưu trữ (Lake vs. Warehouse vs. Lakehouse)

### 3.1 Kết luận kiến trúc: Hybrid Medallion Lakehouse + Analytical Data Warehouse

> **Trả lời thẳng & tường minh**: Dự án này **không** chỉ là một Data Lake thuần túy, cũng **không** chỉ là một Data Warehouse truyền thống. Hệ thống áp dụng kiến trúc **Hybrid Medallion Lakehouse + Analytical Data Warehouse**, kết hợp điểm mạnh của cả hai thế giới:
>
> - **MinIO (S3-compatible Object Storage)** đảm nhiệm trục **Data Lake (`bronze/`, `quarantine/`) → Data Lakehouse (`silver/` Apache Parquet)** với khả năng tách biệt lưu trữ và tính toán (decoupled storage & compute), lưu trữ bất biến (immutable raw) và hỗ trợ replay toàn phần.
> - **PostgreSQL 16 + `dbt-core`** đảm nhiệm tầng **Analytical Data Warehouse & Serving (`raw` → `staging` → `intermediate` → `marts` + `meta`)** để mô hình hóa Kimball Star Schema, thực thi ACID/FK constraints, chạy dbt tests và phục vụ truy vấn độ trễ thấp cho BI Dashboard & REST API.

### 3.2 So sánh Data Lake vs. Data Warehouse vs. Data Lakehouse và ánh xạ vào dự án

| Tiêu chí | Data Lake | Data Warehouse | Data Lakehouse | Ánh xạ trong Weather Platform |
|---|---|---|---|---|
| **Kiểu dữ liệu** | Thô (raw), bán cấu trúc (JSON, CSV, logs), phi cấu trúc | Có cấu trúc chặt chẽ, schema cố định | Có cấu trúc & bán cấu trúc trên Object Storage | `bronze/` lưu raw `.json.gz`; `silver/` lưu Parquet chuẩn hóa; PostgreSQL lưu bảng quan hệ & Star Schema |
| **Chiến lược Schema** | Schema-on-Read | Schema-on-Write | Schema-on-Write + Schema Evolution | Bronze giữ nguyên payload gốc; Contract Gate ép schema trước khi ghi `silver/`; PostgreSQL & dbt ép schema tại Warehouse |
| **Định dạng lưu trữ** | File thô trên Object Storage (S3/MinIO) | Storage nội bộ tối ưu cột/hàng của DBMS | Định dạng cột mở (Apache Parquet) + Table Format (Delta/Iceberg) | MinIO `bronze/` (`.json.gz`), `silver/` (**Parquet + Snappy** phân vùng Hive), sẵn sàng nâng cấp Iceberg/Delta |
| **ACID & Quản trị chất lượng** | Thấp (dễ biến thành Data Swamp nếu thiếu kiểm soát) | Rất cao (ACID, constraints, transactions) | Cao (ACID metadata, time-travel, contract enforcement) | Quarantine bucket ngăn Data Swamp; PostgreSQL 16 + dbt tests đảm bảo toàn vẹn khóa chính/ngoại |
| **Chi phí lưu trữ** | Rất rẻ (Object Storage) | Cao hơn (compute + block storage gắn liền) | Rẻ (tách biệt Storage & Compute) | Dữ liệu raw & lịch sử lớn nằm trên MinIO giá rẻ; chỉ dữ liệu sạch/phục vụ phân tích được nạp lên PostgreSQL |
| **Hiệu năng BI / OLAP** | Chậm nếu quét trực tiếp JSON thô | Rất nhanh với SQL, JOIN, index, BI tools | Nhanh với engine đọc Parquet (DuckDB, Trino, Spark) | DuckDB/Polars truy vấn trực tiếp `silver/`; Metabase/Superset & API truy vấn trực tiếp `marts.*` trên PostgreSQL |

### 3.3 Vai trò chi tiết của từng lớp lưu trữ

#### A. MinIO (S3-compatible Object Storage — `http://localhost:9000`, Console `:9001`) — Tầng Data Lake → Data Lakehouse

MinIO được khởi tạo tự động qua service `minio-init` với **3 buckets tách biệt trách nhiệm**, ánh xạ 1-1 với các hàm sinh key chuẩn trong `src/weather_platform/storage.py`:

1. **Bucket `bronze` (Data Lake thuần — Raw Immutable Zone)**:
   - Lưu giữ nguyên bản JSON trả về từ Open-Meteo / Visual Crossing sau khi nén gzip (`.json.gz`).
   - Quy ước đường dẫn (`build_bronze_key`):
     ```text
     s3://bronze/source={source}/location={location_slug}/dt={YYYY-MM-DD}/raw.json.gz
     ```
   - **Vai trò**: Nguồn sự thật gốc (Single Source of Raw Truth) cho phép **audit** và **replay** toàn bộ tầng Transform/Load khi sửa logic nghiệp vụ hoặc thay đổi schema mà **không cần gọi lại API bên ngoài**.

2. **Bucket `quarantine` (Dead-Letter & Data Quality Isolation Zone)**:
   - Cách ly các bản ghi hoặc payload vi phạm **Data Contract** (sai kiểu dữ liệu, thiếu trường bắt buộc, giá trị vật lý bất hợp lý như nhiệt độ ngoài `[-50, 60]°C` hoặc độ ẩm ngoài `[0, 100]%`, slug không có trong `locations.yaml`).
   - Quy ước đường dẫn (`build_quarantine_key`):
     ```text
     s3://quarantine/source={source}/location={location_slug}/dt={YYYY-MM-DD}/run_id={run_id}.json.gz
     ```
   - **Vai trò**: Ngăn dữ liệu bẩn làm ô nhiễm `silver/` hoặc làm sập toàn bộ batch; đội ngũ kỹ sư có thể kiểm tra nguyên nhân, đối chiếu `meta.pipeline_runs.rows_quarantined` và xử lý lại có kiểm soát.

3. **Bucket `silver` (Data Lakehouse — Curated Columnar Zone)**:
   - Chứa dữ liệu đã làm sạch, chuẩn hóa đơn vị đo, chuyển đổi chuẩn mốc thời gian UTC (`TIMESTAMPTZ`), loại trùng lặp và vượt qua cổng kiểm định Data Contract.
   - Định dạng **Apache Parquet (nén Snappy)** phân vùng chuẩn Hive (`build_silver_key`):
     ```text
     s3://silver/{dataset}/year={YYYY}/month={MM}/location={location_slug}/data.parquet
     ```
   - **Vai trò**: Tầng Lakehouse cốt lõi tách biệt Storage & Compute — có thể truy vấn trực tiếp bằng **DuckDB** hoặc **Polars** qua S3 API với partition pruning, và là nền tảng tự nhiên để mở rộng lên table format mở (**Delta Lake** hoặc **Apache Iceberg**) khi dữ liệu tăng trưởng lên hàng chục triệu dòng.

#### B. PostgreSQL 16 (`postgres:16-alpine`, cổng `5432`) + `dbt-core` — Tầng Analytical Data Warehouse & Serving

Instance PostgreSQL 16 vận hành hai database độc lập được khởi tạo tự động bởi `infra/postgres/init/01_init_databases_and_schemas.sql`:
- Database `airflow`: lưu trữ metadata vận hành của Apache Airflow (tách biệt hoàn toàn với dữ liệu phân tích).
- Database `weather_dwh`: kho dữ liệu phân tích với **5 schemas** phân tầng chặt chẽ:

| Schema | Vai trò kiến trúc | Các bảng chính (theo `infra/postgres/init/`) | Người/công cụ ghi chính |
|---|---|---|---|
| `meta` | Observability & Audit vận hành | `meta.pipeline_runs` (lưu `run_id`, `pipeline_name`, `source`, `location_slug`, `target_date`, `status`, `rows_extracted`, `rows_loaded`, `rows_quarantined`, `duration_ms`, `error_message`) | Core package `weather_platform.db.log_pipeline_run()` |
| `raw` | Landing Zone đồng bộ từ Silver Parquet | `raw.locations`, `raw.weather_daily`, `raw.weather_hourly`, `raw.air_quality_hourly`, `raw.weather_forecast_hourly` | Python/Polars loader (idempotent upsert) |
| `staging` | Làm sạch cú pháp SQL, ép kiểu, chuẩn hóa tên cột & deduplicate | Các dbt models `stg_open_meteo__*`, `stg_air_quality__*`, `stg_locations` (Giai đoạn 3) | `dbt-core` |
| `intermediate` | Hợp nhất đa nguồn (Weather + AQI + Forecast), tính chỉ số nghiệp vụ | Các dbt models `int_weather_aqi_hourly`, `int_forecast_accuracy` (Giai đoạn 3) | `dbt-core` |
| `marts` | Kimball Star Schema, Analytical Data Marts & SCD Type 2 Snapshots | `marts.dim_location`, `marts.dim_date`, `marts.dim_time`, `marts.fact_weather_daily`, `marts.fact_weather_hourly`, cộng các Data Mart phân tích & snapshots (Giai đoạn 3) | `dbt-core` (đã có DDL khởi tạo sẵn tại `03_create_marts_star_schema.sql`) |

**Tại sao chọn PostgreSQL 16 + `dbt-core` cho tầng Warehouse ở quy mô 1M–5M dòng?**
- **Hiệu quả chi phí & tài nguyên**: Chạy mượt trong <512 MB RAM trên Docker local, không tốn overhead vận hành cluster như ClickHouse/Snowflake/BigQuery khi tập dữ liệu dưới 10 triệu dòng.
- **Đầy đủ năng lực Analytical Engineering**: Hỗ trợ CTE, Window Functions, `TIMESTAMPTZ` đa múi giờ, composite indexes, declarative table partitioning theo tháng/năm khi cần mở rộng, và tương thích 100% với `dbt-postgres`.
- **Kết nối thẳng tầng Serving**: Nối trực tiếp sang **Metabase / Apache Superset** và **REST API** với độ trễ phản hồi hàng chục mili-giây (`search_path` mặc định `public, marts`).

### 3.4 Sơ đồ kiến trúc End-to-End

```mermaid
flowchart LR
    subgraph Sources["1. Upstream Data Sources"]
        OMW["Open-Meteo Weather\n(Archive & 7d Forecast)"]
        OMAQ["Open-Meteo Air Quality\n(PM2.5, PM10, AQI, UV)"]
        VC["Visual Crossing API\n(Optional Reconciliation)"]
    end

    subgraph Orchestration["Orchestration & Core Package"]
        AF["Apache Airflow 3.0.6\n(LocalExecutor + Cosmos)"]
        PKG["weather_platform\n(httpx, tenacity, Polars, Pydantic)"]
        AF --> PKG
    end

    subgraph Lakehouse["2. MinIO S3-Compatible Lakehouse (:9000 / :9001)"]
        BR["Bucket: bronze\nRaw Immutable (.json.gz)"]
        QR["Bucket: quarantine\nContract Violations (.json.gz)"]
        SV["Bucket: silver\nCurated Apache Parquet\n(Hive Partitioned)"]
        DK["DuckDB / Polars\n(Direct Parquet Analytics)"]
        SV -.-> DK
    end

    subgraph Warehouse["3. PostgreSQL 16 Data Warehouse (:5432 / weather_dwh)"]
        META["Schema: meta\npipeline_runs"]
        RAW["Schema: raw\nLanding Tables (Upsert)"]
        STG["Schema: staging\ndbt stg_* models"]
        INT["Schema: intermediate\ndbt int_* models"]
        MARTS["Schema: marts\nStar Schema + Data Marts\n+ SCD Type 2"]
        RAW --> STG --> INT --> MARTS
    end

    subgraph Serving["4. Consumption & Serving"]
        BI["BI Analytics Dashboard\n(Metabase / Superset)"]
        API["REST API & Web UI\n(Flask / FastAPI :5000)"]
    end

    OMW --> PKG
    OMAQ --> PKG
    VC -.-> PKG

    PKG --> BR
    BR -->|"Transform + Contract Gate"| SV
    BR -->|"Validation Failed"| QR
    SV -->|"Idempotent Load"| RAW
    PKG -.->|"Audit Metrics"| META
    AF -->|"dbt build via Cosmos"| STG

    MARTS --> BI
    MARTS --> API
```

### 3.5 Sơ đồ luồng Medallion & Data Contract Gate

```mermaid
flowchart TD
    A["API JSON Response\n(25 Locations x Multi-Source)"] --> B["Bronze Bucket\nsource=.../location=.../dt=YYYY-MM-DD/raw.json.gz"]
    B --> C{"Data Contract Gate\n(Schema, Types, Physical Bounds,\nLocation Catalog)"}
    C -->|"Pass (Valid Rows)"| D["Silver Bucket (Parquet Snappy)\ndataset/year=YYYY/month=MM/location=.../data.parquet"]
    C -->|"Fail (Violations)"| Q["Quarantine Bucket\nsource=.../location=.../dt=YYYY-MM-DD/run_id=....json.gz"]
    D --> E["PostgreSQL raw.*\nIdempotent Upsert (ON CONFLICT)"]
    E --> F["dbt staging -> intermediate -> marts\n(Star Schema, SCD2, dbt tests)"]
    D -.-> M["meta.pipeline_runs\n(extracted, loaded, quarantined, duration_ms)"]
    Q -.-> M
    E -.-> M
```

### 3.6 Architecture Decision Records (ADR)

| ADR | Quyết định | Lý do lựa chọn | Đánh đổi & Khi nào xem xét lại |
|---|---|---|---|
| **ADR-01** | Chọn **Polars + DuckDB** thay vì **Apache Spark** | Với quy mô ~1M–5M dòng (~40–80 MB Parquet), Polars (Rust-backed, đa luồng) và DuckDB xử lý nhanh hơn Spark hàng chục lần do không có JVM startup overhead và chi phí shuffle mạng, đồng thời tiêu tốn rất ít RAM trên máy local. | Khi khối lượng vượt ngưỡng hàng trăm GB – TB hoặc cần xử lý phân tán đa node trên cluster, có thể thay thế compute engine bằng Spark/Trino đọc chung tầng `silver/` Parquet. |
| **ADR-02** | Chọn **`uv`** thay vì `pip` / `.venv` thủ công / Poetry | `uv` giải quyết phụ thuộc cực nhanh, tạo `uv.lock` deterministic, quản lý đồng bộ phiên bản Python (`3.12`) và cài đặt gọn trong Docker (`COPY --from=ghcr.io/astral-sh/uv:latest`). | Đội ngũ cần cài `uv` trên máy dev và CI (đã chuẩn hóa trong `Makefile`). |
| **ADR-03** | Chọn **MinIO (S3-compatible)** thay vì lưu file cục bộ hay phụ thuộc cứng AWS S3 | Cho phép phát triển và kiểm thử trọn vẹn kiến trúc Object Storage & phân vùng S3 ngay trên máy local với chi phí `0 USD`, đồng thời đảm bảo tính portable 1-1 lên AWS S3 qua `boto3` + `S3_ENDPOINT_URL`. | Cần vận hành thêm container MinIO + `minio-init` trong Docker Compose (nhẹ, <150 MB RAM). |
| **ADR-04** | Chọn **Airflow 3.0.6 (`LocalExecutor`) + `astronomer-cosmos`** | `LocalExecutor` chạy song song đa tiến trình trực tiếp trên Postgres mà không cần thêm Redis/RabbitMQ broker (CeleryExecutor). Kiến trúc Airflow 3 tách riêng `api-server` và `dag-processor` cùng **Assets** (`airflow.sdk.Asset`). `astronomer-cosmos` tự động phân giải từng dbt model và dbt test thành Airflow task riêng biệt, cho phép retry cục bộ và theo dõi lineage trực quan thay vì một `BashOperator("dbt run")` hộp đen. | Khi mở rộng lên nhiều worker node độc lập trong production, nâng cấp sang `CeleryExecutor` hoặc `KubernetesExecutor` mà không đổi mã DAG. |

---

## 4. Bộ công cụ & Công nghệ (Tech Stack)

| Tầng kiến trúc | Công nghệ / Thư viện | Trạng thái triển khai | Vai trò cụ thể |
|---|---|---|---|
| **Ngôn ngữ & Runtime** | Python `3.12` (`.python-version`) | Đã triển khai (GĐ 1) | Ngôn ngữ lõi cho ingestion, ETL, kiểm thử và orchestration |
| **Ingestion & HTTP** | `httpx`, `tenacity`, `pydantic` v2, `pydantic-settings`, `pyyaml` | Đã cài đặt (GĐ 1), xây pipeline ở GĐ 2 | Gọi API bất đồng bộ/đồng bộ, retry exponential backoff, quản trị config & location catalog |
| **Lakehouse Storage** | **MinIO** (`RELEASE.2025-09-07T16-13-09Z`), `boto3`, **Apache Parquet (Snappy)** | Đã triển khai (GĐ 1) | Object Storage chuẩn S3 (`bronze`, `silver`, `quarantine`) tương thích AWS S3 |
| **Data Processing & Ad-hoc Query** | **Polars** (`>=1.0`), **DuckDB** (GĐ 2) | Polars đã cài (GĐ 1); DuckDB ở GĐ 2 | Xử lý DataFrame tốc độ cao, ghi/đọc Parquet phân vùng Hive, truy vấn SQL trực tiếp trên Lakehouse |
| **Data Quality & Contracts** | YAML Data Contracts (`contracts/`), **Pandera** (GĐ 2), **dbt tests** (GĐ 3), **Elementary** (GĐ 5) | Scaffolding GĐ 1; tự động hóa GĐ 2–5 | Ép kiểu, kiểm tra miền giá trị vật lý, freshness/completeness và định tuyến `quarantine` |
| **Orchestration** | **Apache Airflow `3.0.6`** (`LocalExecutor`, `api-server`, `dag-processor`), **astronomer-cosmos** (`>=1.11`) | Đã triển khai (GĐ 3) | Lập lịch DAGs, Dynamic Task Mapping, Assets (`airflow.sdk.Asset`), điều phối từng model dbt |
| **Warehouse & Analytics Engineering** | **PostgreSQL 16** (`postgres:16-alpine`), `SQLAlchemy`, `psycopg2-binary`, **`dbt-core` + `dbt-postgres`** (GĐ 3) | Postgres 16 + 5 schemas đã triển khai (GĐ 1); dbt ở GĐ 3 | Kho dữ liệu phân tích, mô hình hóa Kimball Star Schema, SCD Type 2, Data Marts |
| **BI & Serving** | **Metabase** / **Apache Superset** (GĐ 4), **Flask 3 + Gunicorn** (hiện có `--profile api`), nâng cấp **FastAPI** (GĐ 4) | Flask API sẵn sàng qua profile `api`; BI & FastAPI ở GĐ 4 | Trực quan hóa dashboard điều hành & cung cấp REST API phục vụ ứng dụng |
| **Dev Tooling, Testing & CI/CD** | `uv`, `Makefile`, `ruff`, `pytest`, `pytest-cov`, `moto[s3]`, **SQLFluff** & **GitHub Actions** (GĐ 5) | `uv`/`ruff`/`pytest`/`moto` đã triển khai (GĐ 1); CI ở GĐ 5 | Quản lý dependency reproducible, lint/format tự động, unit/integration test và CI pipeline |

---

## 5. Pipeline dữ liệu End-to-End

### 5.1 Luồng xử lý 5 bước chuẩn

1. **Bước 1 — Extract → Bronze (`Data Lake`)**:
   - Đọc danh mục 25 địa điểm từ [config/locations.yaml](../config/locations.yaml).
   - Gọi API Open-Meteo (Weather Archive, Weather 7-day Forecast, Air Quality) và tùy chọn Visual Crossing bằng `httpx` kèm cơ chế retry backoff của `tenacity` và kiểm soát rate-limit.
   - Ghi nguyên bản JSON response nén `.json.gz` vào bucket `bronze` theo khóa `source={source}/location={location_slug}/dt={YYYY-MM-DD}/raw.json.gz`.

2. **Bước 2 — Transform & Data Contract Gate → Silver / Quarantine (`Data Lakehouse`)**:
   - Đọc payload từ `bronze`, chuẩn hóa tên cột, đơn vị đo, chuyển mốc thời gian về `UTC`, tách ngày/giờ cục bộ theo IANA timezone của từng địa điểm và chuẩn hóa điều kiện thời tiết bằng **Polars** & bộ chuẩn hóa `weather_platform.etl.normalizers`.
   - Chạy qua **Data Contract Gate** (đối chiếu rule trong `contracts/silver/` bằng Pandera/Pydantic):
     - Bản ghi hợp lệ → ghi **Apache Parquet (Snappy)** vào bucket `silver` theo phân vùng `{dataset}/year={YYYY}/month={MM}/location={location_slug}/data.parquet`.
     - Bản ghi lỗi → đóng gói kèm lý do vi phạm, ghi vào bucket `quarantine` theo khóa `source={source}/location={location_slug}/dt={YYYY-MM-DD}/run_id={run_id}.json.gz` mà không làm sập các địa điểm/ngày hợp lệ khác.

3. **Bước 3 — Idempotent Load Silver → PostgreSQL `raw.*`**:
   - Nạp dữ liệu sạch từ `silver` Parquet vào các bảng landing (`raw.locations`, `raw.weather_daily`, `raw.weather_hourly`, `raw.air_quality_hourly`, `raw.weather_forecast_hourly`).
   - Sử dụng chiến lược **Upsert** theo khóa chính tổ hợp (`ON CONFLICT (...) DO UPDATE`) để đảm bảo chạy lại nhiều lần không sinh bản ghi trùng.

4. **Bước 4 — Analytics Engineering Modeling & Tests (`dbt-core`)**:
   - **`staging`**: chuẩn hóa naming, casting kiểu dữ liệu, kiểm tra `not_null` và `unique`.
   - **`intermediate`**: kết hợp dữ liệu thời tiết với chất lượng không khí theo `(location_slug, obs_timestamp_utc)`, tính chỉ số tổng hợp (Heat Index, độ lệch nhiệt ngày–đêm, sai số dự báo theo `lead_hours`).
   - **`marts` & `snapshots`**: xây dựng Kimball Star Schema (`dim_location` có lịch sử SCD Type 2, `dim_date`, `dim_time`, `fact_weather_daily`, `fact_weather_hourly`) và các Analytical Data Mart chuyên đề (Extreme Weather Events, Air Quality Alert Index, Forecast Accuracy Tracking), được kiểm định tự động bằng `dbt test`.

5. **Bước 5 — Serving (BI Analytics & REST API)**:
   - **BI Dashboard (Metabase/Superset)** kết nối trực tiếp schema `marts` của `weather_dwh` (hoặc truy vấn ad-hoc `silver/` qua DuckDB).
   - **REST API** (`src/weather_api/`, cổng `5000`) truy vấn dữ liệu đã tổng hợp từ `marts` phục vụ giao diện người dùng và tích hợp bên thứ ba.

### 5.2 Nguyên lý vận hành cốt lõi

- **Idempotency (Tính lũy đẳng ở mọi tầng)**:
  - `bronze`: ghi đè đúng object key theo `(source, location_slug, dt)`.
  - `silver`: ghi đè nguyên partition `(dataset, year, month, location_slug)`.
  - `raw.*`: dùng `PRIMARY KEY` tổ hợp `(source, location_slug, obs_date)` hoặc `(source, location_slug, obs_timestamp_utc)` kết hợp `ON CONFLICT ... DO UPDATE`.
  - `marts.*`: ràng buộc `UNIQUE (location_id, date_id)` / `(location_id, date_id, time_id)` và dbt incremental strategy (`delete+insert` / `merge`).
- **Backfill an toàn**: Hỗ trợ chạy nạp bù theo khoảng ngày (`start_date`, `end_date`) và tập con `location_slug` cho toàn bộ 2 năm lịch sử mà không ảnh hưởng dữ liệu sản xuất, tự động chia lô (chunking theo tháng) để tránh quá tải API.
- **Observability (Giám sát & Truy vết)**:
  - Structured logging (`src/weather_platform/logging.py`) gắn ngữ cảnh `run_id`, `source`, `location_slug`.
  - Mỗi lượt thực thi pipeline ghi bản ghi audit vào bảng `meta.pipeline_runs` thông qua `PipelineRunRecord` & `log_pipeline_run()` trong `src/weather_platform/db.py`, theo dõi đầy đủ `rows_extracted`, `rows_loaded`, `rows_quarantined`, `duration_ms`, `status`, `error_message`.

---

## 6. Chi tiết lộ trình triển khai các Giai đoạn (Roadmap Details)

> **Lưu ý về quy ước Git**: Tên giai đoạn dưới đây chỉ dùng để quản lý lộ trình sản phẩm. Khi phát triển trên Git, **KHÔNG đặt tên branch theo số giai đoạn** (`phase-1`, `phase-2`...); mỗi tính năng/hạng mục kỹ thuật sử dụng tên branch tường minh theo [docs/conventions/git-branching.md](./conventions/git-branching.md).

### Giai đoạn 1 — Nền tảng Hạ tầng Local, Core Package & Cấu trúc Enterprise *(Đã hoàn thành — PR #1)*

> Tài liệu chi tiết (tiếng Anh): **[docs/milestones/01-platform-foundation.md](./milestones/01-platform-foundation.md)**

- **Mục tiêu**: Xây dựng hạ tầng local reproducible hoàn toàn bằng Docker Compose, đóng gói thư viện lõi `weather_platform`, chuẩn hóa danh mục 25 địa điểm và cấu trúc thư mục doanh nghiệp sạch sẽ.
- **Hạng mục công việc cụ thể**:
  - Thiết lập Docker Compose cho PostgreSQL 16 (2 DB `weather_dwh` & `airflow`, 5 schemas + DDL khởi tạo), MinIO (auto-create 3 buckets `bronze`, `silver`, `quarantine`), Apache Airflow 2.10.5 (`LocalExecutor`) và profile `api` cho Flask.
  - Quản lý môi trường Python 3.12 bằng `uv` (`pyproject.toml`, `uv.lock`) và `Makefile` chuẩn hóa thao tác dev.
  - Xây dựng core package `src/weather_platform/` (`config.py`, `locations.py`, `storage.py`, `db.py`, `logging.py`, `etl/normalizers.py`) kèm unit test (`pytest` + `moto[s3]`).
  - Viết DAG kiểm tra sức khỏe nền tảng `orchestration/airflow/dags/platform_healthcheck_dag.py` (`dag_id="platform_healthcheck"`).
  - Tái cấu trúc thư mục doanh nghiệp, hoàn thiện tài liệu kiến trúc (`docs/project-overview.md`), quy ước Git (`docs/conventions/git-branching.md`) và định hướng Data Contracts (`contracts/README.md`).
- **Deliverables**: `docker-compose.yml`, `infra/postgres/init/*.sql`, `config/locations.yaml`, `src/weather_platform/`, `tests/unit/`, `orchestration/airflow/dags/platform_healthcheck_dag.py`, `docs/`, `contracts/README.md`.
- **Definition of Done (DoD)**: `make validate-compose`, `make lint`, `make test` đều xanh; `docker compose up -d` khởi chạy thành công Postgres/MinIO/Airflow; DAG `platform_healthcheck` xác nhận kết nối đủ 3 buckets MinIO, Postgres và 25 địa điểm.
- **Ví dụ branch tường minh**:
  - `feat/airflow-minio-postgres-foundation` *(đã merge qua PR #1)*
  - `docs/architecture-and-git-conventions`

### Giai đoạn 2 — Data Contracts, Multi-Source Ingestion, Medallion Lakehouse & Backfill 2 năm *(Đã hoàn thành — PR #4)*

> Tài liệu chi tiết (tiếng Anh): **[docs/milestones/02-ingestion-lakehouse-backfill.md](./milestones/02-ingestion-lakehouse-backfill.md)**

- **Mục tiêu**: Đưa dữ liệu thật từ đa nguồn (Open-Meteo Weather Archive, 7-day Forecast, Air Quality và tùy chọn Visual Crossing) chảy xuyên suốt từ API → Bronze → Contract Gate → Silver Parquet / Quarantine → PostgreSQL `raw.*`, hoàn tất backfill 2 năm (~900K–1M+ dòng).
- **Hạng mục công việc cụ thể**:
  - Định nghĩa đầy đủ YAML contracts trong `contracts/bronze/` và `contracts/silver/` cho 4 dataset chính; xây dựng tầng kiểm định tự động bằng **Pandera + Polars** với cơ chế định tuyến bản ghi lỗi sang `quarantine`.
  - Phát triển bộ extractor bất đồng bộ/retry (`httpx` + `tenacity`) cho Open-Meteo Archive, Open-Meteo Forecast, Open-Meteo Air Quality và Visual Crossing reconciliation.
  - Xây dựng tầng transform Polars xuất Apache Parquet (Snappy) phân vùng Hive và bộ loader nạp idempotent vào `raw.*` kèm ghi log audit `meta.pipeline_runs`.
  - Xây dựng CLI / script backfill 2 năm có checkpointing và kiểm chứng truy vấn ad-hoc trực tiếp trên `silver/` bằng **DuckDB**.
- **Deliverables**: `contracts/bronze/*.yaml`, `contracts/silver/*.yaml`, modules ingestion/transform/loader trong `src/weather_platform/`, bộ integration test end-to-end, dữ liệu backfill 2 năm đầy đủ trên MinIO & `raw.*`.
- **Definition of Done (DoD)**: Hoàn tất backfill 2 năm cho đủ 25 địa điểm với tỷ lệ completeness >99%, chạy lại cùng khoảng ngày không tạo bản ghi trùng (idempotency verified), bản ghi lỗi bị cách ly đúng vào `quarantine` và ghi nhận số liệu chính xác trong `meta.pipeline_runs`.
- **Ví dụ branch tường minh**:
  - `feat/open-meteo-bronze-ingestion`
  - `feat/silver-parquet-pandera-contracts`
  - `feat/raw-postgres-idempotent-loader`
  - `feat/two-year-historical-backfill`

### Giai đoạn 3 — Điều phối Airflow & Analytics Engineering (`dbt-core` + `astronomer-cosmos`) *(Đã triển khai — nhánh `feat/dbt-star-schema-airflow-cosmos`)*

> Tài liệu chi tiết (tiếng Anh): **[docs/milestones/03-orchestration-and-dbt-marts.md](./milestones/03-orchestration-and-dbt-marts.md)**

- **Mục tiêu**: Tự động hóa hoàn toàn chuỗi pipeline hằng ngày bằng các tính năng hiện đại của Airflow và chuyển toàn bộ logic mô hình hóa phân tích sang `dbt-core`.
- **Hạng mục công việc cụ thể**:
  - Thiết kế DAG ingestion dùng **Dynamic Task Mapping** (`expand()`) theo từng nhóm địa điểm/nguồn và kích hoạt dây chuyền dựa trên **Airflow Datasets** (Data-Aware Scheduling).
  - Khởi tạo dự án dbt trong `warehouse/dbt/` với phân tầng `staging` → `intermediate` → `marts`, triển khai Kimball Star Schema, **SCD Type 2 snapshots** cho `dim_location`, và các Data Mart phân tích chuyên sâu:
    - `mart_city_weather_aqi_daily`: tổng hợp thời tiết + chỉ số ô nhiễm không khí + cảnh báo nhiệt/UV theo thành phố.
    - `mart_forecast_accuracy`: đánh giá sai số dự báo (MAE, RMSE, bias) theo `lead_hours` và vùng khí hậu.
    - `mart_extreme_weather_events`: phát hiện nắng nóng cực đoan, mưa lớn, ô nhiễm bụi mịn vượt ngưỡng WHO/US AQI.
  - Tích hợp **`astronomer-cosmos`** để render từng dbt model/test thành Airflow TaskGroup độc lập kèm `dbt docs` và `contracts/gold/`.
- **Deliverables**: Các DAG điều phối trong `orchestration/airflow/dags/`, toàn bộ dự án dbt trong `warehouse/dbt/` (models, snapshots, macros, tests, docs), `contracts/gold/*.yaml`.
- **Definition of Done (DoD)**: Pipeline chạy tự động End-to-End trong Airflow không cần can thiệp thủ công; 100% `dbt test` (generic + singular tests) pass; lineage graph từ `raw` → `marts` hiển thị rõ trên Airflow UI & dbt Docs.
- **Ví dụ branch tường minh**:
  - `feat/dbt-star-schema-marts`
  - `feat/dbt-location-scd2-snapshots`
  - `feat/airflow-cosmos-orchestration`

### Giai đoạn 4 — Tầng Serving: BI Analytics Dashboard & REST API

- **Mục tiêu**: Biến dữ liệu phân tích trong `marts` thành sản phẩm đầu ra trực quan cho người dùng nghiệp vụ (BI) và lập trình viên/ứng dụng (API).
- **Hạng mục công việc cụ thể**:
  - Tích hợp **Metabase** (hoặc **Apache Superset**) vào `docker-compose.yml` (profile `bi`), xây dựng 3–4 dashboard phân tích hoàn chỉnh: Tổng quan Thời tiết & AQI Việt Nam–ASEAN, Xu hướng khí hậu & Biến đổi theo vùng, Chất lượng không khí & Cảnh báo sức khỏe, Đánh giá độ chính xác mô hình dự báo.
  - Nâng cấp tầng API (`src/weather_api/`): cung cấp các endpoint chuẩn hóa có phân trang, lọc theo `location_slug`/khoảng ngày, tài liệu OpenAPI (Swagger) đọc trực tiếp từ schema `marts` (duy trì hoặc nâng cấp từ Flask sang FastAPI tùy nhu cầu).
- **Deliverables**: Service BI trong `docker-compose.yml`, bản export dashboard/queries, REST API endpoints + API tests.
- **Definition of Done (DoD)**: Người dùng khởi chạy stack local có thể truy cập BI Dashboard với dữ liệu 2 năm mượt mà (<2s/biểu đồ) và gọi thành công các REST API endpoints với test coverage đầy đủ.
- **Ví dụ branch tường minh**:
  - `feat/metabase-weather-dashboards`
  - `feat/api-marts-analytics-endpoints`

### Giai đoạn 5 — Observability, CI/CD & Portfolio/CV Packaging

- **Mục tiêu**: Đưa chất lượng kỹ thuật lên chuẩn production: tự động kiểm tra mã nguồn, SQL linting, giám sát Data Observability và hoàn thiện hồ sơ trình diễn kỹ thuật.
- **Hạng mục công việc cụ thể**:
  - Thiết lập **GitHub Actions** tự động chạy trên mỗi Pull Request: `ruff check`, `ruff format --check`, `pytest` (unit + coverage), validate `docker-compose.yml`, validate YAML contracts, **SQLFluff** cho SQL/dbt và `dbt parse`/`dbt build` trên môi trường CI.
  - Tích hợp **Elementary Data** (dbt observability) kết hợp báo cáo từ `meta.pipeline_runs` để theo dõi anomaly volume, freshness và tỷ lệ quarantine; bổ sung cảnh báo Slack/Webhook khi pipeline lỗi.
  - Hoàn thiện tài liệu kiến trúc tổng thể, ảnh chụp dashboard/Airflow/dbt lineage, benchmark hiệu năng Polars/DuckDB và hướng dẫn chạy 1 lệnh cho nhà tuyển dụng/đánh giá kỹ thuật.
- **Deliverables**: `.github/workflows/*.yml`, cấu hình `.sqlfluff`, báo cáo Elementary, tài liệu demo & case study hoàn chỉnh.
- **Definition of Done (DoD)**: Mọi PR đều đi qua CI gate xanh 100%, báo cáo Data Observability sinh tự động sau mỗi lần chạy dbt, dự án sẵn sàng trình diễn chuyên nghiệp trên GitHub/Portfolio.
- **Ví dụ branch tường minh**:
  - `ci/github-actions-lint-and-dbt-test`
  - `feat/elementary-data-observability`
  - `docs/portfolio-benchmarks-and-demo`

---

## 7. Cấu trúc thư mục chuẩn dự án

Dự án được tổ chức theo cấu trúc **Enterprise Data Platform** tách bạch rõ trách nhiệm giữa cấu hình, hợp đồng dữ liệu, hạ tầng, điều phối, mã nguồn lõi, tầng API, kho dữ liệu dbt và kiểm thử:

```text
weather-platform/
├── config/                                 # Cấu hình tĩnh theo domain
│   └── locations.yaml                      # Danh mục chuẩn 25 địa điểm (20 VN + 5 ASEAN)
├── contracts/                              # Data Contracts (Bronze / Silver / Gold YAML)
│   ├── README.md                           # Quy chuẩn hợp đồng dữ liệu & mẫu Silver contract
│   ├── bronze/                             # 4 hợp đồng phát hiện schema drift từ Upstream API
│   │   ├── open_meteo_air_quality.yaml
│   │   ├── open_meteo_forecast.yaml
│   │   ├── open_meteo_weather.yaml
│   │   └── visual_crossing_weather.yaml
│   └── silver/                             # 4 hợp đồng Lakehouse (Pandera Gate ↔ raw.* DDL)
│       ├── air_quality_hourly.yaml
│       ├── weather_daily.yaml
│       ├── weather_forecast_hourly.yaml
│       └── weather_hourly.yaml
├── docs/                                   # Tài liệu kỹ thuật & tài nguyên hình ảnh
│   ├── assets/                             # Sơ đồ kiến trúc, schema, ảnh giao diện
│   ├── conventions/
│   │   └── git-branching.md                # Quy chuẩn đặt tên branch, commit & PR
│   ├── milestones/                         # Báo cáo kỹ thuật chi tiết từng phase (English)
│   │   ├── README.md                       # Danh mục & template chuẩn cho các milestone
│   │   ├── 01-platform-foundation.md       # Báo cáo hoàn thành Giai đoạn 1 & Database Design
│   │   └── 02-ingestion-lakehouse-backfill.md # Báo cáo hoàn thành Giai đoạn 2 (Ingestion/Contracts/Lakehouse)
│   └── project-overview.md                 # Tài liệu tổng quan & kiến trúc dự án (file này)
├── infra/                                  # Hạ tầng & Dockerfiles (Infrastructure)
│   ├── docker/
│   │   ├── airflow/
│   │   │   └── Dockerfile                  # Custom image Airflow 2.10.5 + Python 3.12 + uv
│   │   └── api/
│   │       └── Dockerfile                  # Production image cho Weather API (Gunicorn :5000)
│   ├── postgres/
│   │   └── init/                           # Script khởi tạo tự động PostgreSQL 16 (idempotent)
│   │       ├── 01_init_databases_and_schemas.sql
│   │       ├── 02_create_raw_and_meta_tables.sql
│   │       └── 03_create_marts_star_schema.sql
│   └── legacy-aws-lambda/                  # Tham chiếu pipeline v1 trên AWS Lambda
│       ├── extract/extract.py
│       ├── transform/transform.py
│       └── load/load.py
├── orchestration/                          # Tầng điều phối pipeline
│   └── airflow/
│       └── dags/
│           └── platform_healthcheck_dag.py # DAG kiểm tra sức khỏe hạ tầng (platform_healthcheck)
├── src/                                    # Mã nguồn Python chính
│   ├── weather_platform/                   # Core DE package (được cài vào Airflow & dev env)
│   │   ├── cli.py                          # CLI thống nhất (`weather-platform`: ingest-daily, backfill, audit-silver)
│   │   ├── config.py                       # Pydantic v2 BaseSettings (Postgres, S3/MinIO, APIs)
│   │   ├── locations.py                    # Loader & validator cho 25 địa điểm
│   │   ├── storage.py                      # S3-compatible client & Medallion key builders
│   │   ├── db.py                           # SQLAlchemy/psycopg2 helpers & meta.pipeline_runs audit
│   │   ├── logging.py                      # Structured logging helpers
│   │   ├── analytics/                      # Truy vấn phân tích DuckDB trực tiếp trên Silver Parquet
│   │   │   └── duckdb_queries.py           # SilverDuckDBAnalytics (local + S3 httpfs, zero-copy Polars)
│   │   ├── contracts/                      # Tải YAML Contracts & Pandera/Bronze validators
│   │   │   ├── loader.py                   # Pydantic v2 contract models & YAML loader
│   │   │   └── validators.py               # Bronze schema-drift check & Pandera Polars Silver gate
│   │   ├── etl/                            # Chuẩn hóa & Silver/Quarantine pipeline
│   │   │   ├── normalizers.py              # Hàm chuẩn hóa dữ liệu thời tiết thuần Python
│   │   │   ├── transforms.py               # Polars transformers đa nguồn, WMO map & IANA UTC/local
│   │   │   └── silver_pipeline.py          # Bronze -> Contract Gate -> Silver Parquet / Quarantine
│   │   ├── ingestion/                      # Multi-source HTTP clients & Bronze writer
│   │   │   ├── http_client.py              # ResilientHttpClient (httpx + tenacity + pacing)
│   │   │   ├── open_meteo.py               # OpenMeteoClient (Archive, Forecast, Air Quality) & chunking
│   │   │   ├── visual_crossing.py          # VisualCrossingClient (optional reconciliation)
│   │   │   └── bronze_writer.py            # Bronze envelope (.json.gz) & resumable skip_existing
│   │   └── warehouse/                      # PostgreSQL raw.* bulk loader
│   │       └── loader.py                   # Idempotent execute_values upsert & pipeline audit
│   └── weather_api/                        # Tầng Serving Web UI & REST API (Flask/Gunicorn)
│       ├── app.py
│       ├── config.py
│       ├── routes/
│       ├── static/
│       └── templates/
├── tests/                                  # Bộ kiểm thử tự động (pytest)
│   ├── conftest.py                         # Shared fixtures (moto S3, test settings)
│   ├── unit/                               # Unit tests cô lập 100% offline (252 tests)
│   │   ├── test_cli.py
│   │   ├── test_config.py
│   │   ├── test_contracts.py
│   │   ├── test_db_and_logging.py
│   │   ├── test_duckdb_analytics.py
│   │   ├── test_ingestion.py
│   │   ├── test_locations.py
│   │   ├── test_normalizers.py
│   │   ├── test_silver_pipeline.py
│   │   ├── test_storage.py
│   │   └── test_warehouse_loader.py
│   └── integration/                        # Integration tests chạy trên Docker Postgres + MinIO thật
│       ├── .gitkeep
│       └── test_phase2_e2e_pipeline.py     # Live E2E Medallion + DuckDB test suite (7 tests)
├── warehouse/                              # Tầng Analytics Engineering
│   └── dbt/                                # Dự án dbt-core (staging / intermediate / marts, GĐ 3)
│       └── .gitkeep
├── docker-compose.yml                      # Định nghĩa toàn bộ local stack (Postgres, MinIO, Airflow, API)
├── Makefile                                # Lệnh rút gọn chuẩn hóa (sync, up, lint, test, validate-compose)
├── pyproject.toml                          # Khai báo package, dependencies, Ruff & Pytest config
├── uv.lock                                 # Lockfile phụ thuộc deterministic do uv quản lý
├── .env.example                            # Mẫu biến môi trường cho cấu hình local
├── .python-version                         # Ghim phiên bản Python 3.12
└── README.md                               # Trang giới thiệu nhanh & hướng dẫn khởi chạy dự án
```

---

## 8. Định hướng Data Contracts & Quy ước phát triển

### 8.1 Vai trò của Data Contracts tại các biên giới dữ liệu

Trong một nền tảng dữ liệu đa nguồn, rủi ro lớn nhất là **silent data corruption** (API đổi tên cột, trả về `NaN`/giá trị âm vô lý, thiếu múi giờ hoặc trễ dữ liệu làm sai lệch biểu đồ BI). Dự án áp dụng **Data Contracts** dạng YAML được quản lý phiên bản ngay trong repo tại thư mục `contracts/` để thiết lập cam kết rõ ràng tại 3 biên giới:

1. **Producer/API → Bronze (`contracts/bronze/`)**: phát hiện sớm **schema drift** từ Open-Meteo / Visual Crossing trước khi xử lý.
2. **Bronze → Silver (`contracts/silver/`)**: cổng kiểm định bắt buộc (Pandera/Pydantic) về kiểu dữ liệu, nullability, khóa chính và **miền giá trị vật lý** — vi phạm sẽ tự động định tuyến sang bucket `quarantine`.
3. **Silver/Warehouse → Gold/Marts (`contracts/gold/`)**: cam kết cấu trúc ổn định giữa Analytics Engineering (`dbt`) với người tiêu thụ cuối (BI Dashboard & REST API), ngăn breaking changes ngoài ý muốn.

### 8.2 Tài liệu liên quan

- Quy chuẩn Data Contracts & mẫu cấu hình YAML cho tầng Silver: **[contracts/README.md](../contracts/README.md)**
- Quy chuẩn đặt tên Git Branch, Conventional Commits & quy trình Pull Request: **[docs/conventions/git-branching.md](./conventions/git-branching.md)**
- Danh mục 25 địa điểm chuẩn hóa: **[config/locations.yaml](../config/locations.yaml)**
- Hướng dẫn khởi chạy nhanh dự án: **[README.md](../README.md)**
