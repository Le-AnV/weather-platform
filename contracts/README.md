# Data Contracts — Weather Platform

Thư mục `contracts/` là nơi lưu trữ và quản lý phiên bản toàn bộ **Data Contracts** (hợp đồng dữ liệu) của nền tảng `weather-platform` dưới dạng file YAML khai báo (declarative).

---

## 1. Mục đích của Data Contracts trong nền tảng

Trong hệ thống dữ liệu đa nguồn (Open-Meteo Weather, Open-Meteo Air Quality, Visual Crossing), dữ liệu đi qua nhiều tầng từ API bên ngoài đến Lakehouse và kho dữ liệu phân tích. Nếu không có hợp đồng rõ ràng, chỉ một thay đổi nhỏ từ upstream (đổi tên trường, trả về giá trị null bất thường, lệch múi giờ hoặc đơn vị đo) có thể âm thầm làm sai lệch dữ liệu BI (**silent data corruption**).

Data Contracts giải quyết bài toán này bằng cách biến mọi kỳ vọng về dữ liệu thành **mã nguồn có thể kiểm định tự động (Contracts-as-Code)**:

- **Rõ ràng hóa trách nhiệm** giữa Producer (ingestion / ETL) và Consumer (Warehouse, dbt, BI Dashboard, REST API).
- **Ép kiểu & kiểm định miền giá trị vật lý** (Schema & Physical Bounds Enforcement) ngay trước khi dữ liệu đi vào tầng `silver` và `marts`.
- **Cách ly lỗi có kiểm soát (Quarantine Routing)**: bản ghi vi phạm hợp đồng được đẩy vào bucket `quarantine` thay vì làm sập toàn bộ pipeline hoặc làm bẩn dữ liệu sạch.
- **Quản trị thay đổi (Schema Evolution)**: phân biệt rạch ròi thay đổi tương thích ngược (*non-breaking*) và phá vỡ tương thích (*breaking*) qua semantic versioning.

---

## 2. Cấu trúc thư mục dự kiến (Medallion Contract Boundaries)

Ở các giai đoạn tiếp theo (bắt đầu từ Giai đoạn 2), `contracts/` sẽ được tổ chức thành **3 thư mục con** ứng với 3 biên giới dữ liệu chính của hệ thống:

```text
contracts/
├── README.md                              # Tài liệu quy chuẩn Data Contracts (file này)
├── bronze/                                # [GĐ 2] Hợp đồng payload gốc từ Upstream API
│   ├── open_meteo_weather.yaml            # Kiểm tra cấu trúc JSON & metadata tối thiểu (schema drift)
│   ├── open_meteo_air_quality.yaml
│   └── open_meteo_forecast.yaml
├── silver/                                # [GĐ 2] Hợp đồng Parquet Lakehouse (Pandera Gate)
│   ├── weather_hourly.yaml                # Dữ liệu thời tiết theo giờ (UTC + physical bounds)
│   ├── weather_daily.yaml                 # Dữ liệu thời tiết tổng hợp theo ngày
│   ├── air_quality_hourly.yaml            # Dữ liệu PM2.5, PM10, US/EU AQI, khí thải & UV
│   └── weather_forecast_hourly.yaml       # Snapshots dự báo 7 ngày theo lead_hours
└── gold/                                  # [GĐ 3] Hợp đồng Data Marts & Star Schema (dbt Contracts)
    ├── fact_weather_daily.yaml            # Cam kết schema cho BI Dashboard & REST API
    ├── fact_weather_hourly.yaml
    └── mart_forecast_accuracy.yaml
```

### Vai trò kiểm định tại từng biên giới

| Biên giới | Thư mục Contract | Công cụ thực thi | Hành động khi vi phạm |
|---|---|---|---|
| **Upstream API → Bronze** | `contracts/bronze/` | Pydantic v2 validator lúc Extract | Ghi cảnh báo schema drift vào log + `meta.pipeline_runs`; dừng batch nếu thiếu khóa bắt buộc (`latitude`, `longitude`, `hourly`/`daily`). |
| **Bronze → Silver** | `contracts/silver/` | **Pandera + Polars** Contract Gate | Đẩy bản ghi lỗi sang bucket `quarantine` (`run_id=...json.gz`), tăng `rows_quarantined`; chỉ fail pipeline nếu tỷ lệ lỗi vượt ngưỡng SLA (`max_quarantine_ratio`). |
| **Warehouse → Gold / Serving** | `contracts/gold/` | **`dbt-core` model contracts** (`enforced: true`) + `dbt test` + CI | Chặn build/merge trong CI nếu xóa cột, đổi kiểu dữ liệu hoặc vi phạm khóa chính/ngoại đang phục vụ Metabase & API. |

---

## 3. Các thành phần chuẩn của một file Contract YAML

Mỗi file contract YAML trong `contracts/` cần khai báo đầy đủ 7 khối thông tin sau:

1. **`contract`**: siêu dữ liệu định danh (`id`, `version` theo SemVer, `layer`, `dataset`, `owner`, `status`).
2. **`storage`**: vị trí vật lý tương ứng với `ObjectStorageClient` trong `src/weather_platform/storage.py` (bucket, format, compression, Hive partition template) và bảng đích trong PostgreSQL (`raw.*` hoặc `marts.*`).
3. **`primary_key` & `schema`**: danh sách cột, kiểu dữ liệu, `nullable`, đơn vị đo (`unit`), miền giá trị vật lý (`min` / `max`) và mô tả nghiệp vụ.
4. **`quality_rules`**: các quy tắc liên cột (cross-column invariants, ví dụ `tempmin <= temp <= tempmax`) và đối chiếu khóa ngoại logic (ví dụ `location_slug` phải tồn tại trong [config/locations.yaml](../config/locations.yaml)).
5. **`sla`**: cam kết độ tươi dữ liệu (**Freshness**), độ đầy đủ (**Completeness**) và ngưỡng lỗi tối đa (**Max Quarantine Ratio**).
6. **`quarantine`**: chính sách định tuyến dữ liệu vi phạm (bucket đích, quy ước key, chế độ `quarantine_row` hay `fail_pipeline`).
7. **`evolution_policy`**: quy tắc thay đổi schema (thêm cột nullable = `MINOR`, đổi tên/xóa/thu hẹp kiểu cột = `MAJOR` kèm thời gian deprecation).

---

## 4. Mẫu chuẩn Contract YAML — `weather_hourly` (Silver Layer)

Dưới đây là mẫu chuẩn (reference template) cho dataset `weather_hourly` ở tầng Silver — ánh xạ trực tiếp với quy ước phân vùng trong `src/weather_platform/storage.py` và bảng landing `raw.weather_hourly` trong [02_create_raw_and_meta_tables.sql](../infra/postgres/init/02_create_raw_and_meta_tables.sql):

```yaml
contract:
  id: weather-platform.silver.weather_hourly
  version: "1.0.0"
  layer: silver
  dataset: weather_hourly
  owner: data-engineering
  status: draft # draft -> active -> deprecated
  description: >
    Cleaned and standardized hourly weather observations across 25 Vietnam
    and ASEAN locations, stored as Hive-partitioned Apache Parquet on MinIO/S3.

storage:
  bucket: silver
  format: parquet
  compression: snappy
  path_template: "weather_hourly/year={YYYY}/month={MM}/location={location_slug}/data.parquet"
  warehouse_target: "raw.weather_hourly"

primary_key:
  - source
  - location_slug
  - obs_timestamp_utc

schema:
  - name: source
    type: string
    nullable: false
    allowed_values: ["open_meteo", "visual_crossing"]
    description: "Upstream data provider identifier."

  - name: location_slug
    type: string
    nullable: false
    reference: "config/locations.yaml#locations[].slug"
    description: "Canonical kebab-case location slug (25 Vietnam & ASEAN cities)."

  - name: obs_timestamp_utc
    type: timestamptz
    nullable: false
    timezone: UTC
    description: "Observation timestamp normalized to UTC."

  - name: obs_date
    type: date
    nullable: false
    description: "Observation calendar date in the location's local timezone."

  - name: obs_hour
    type: int16
    nullable: false
    bounds: { min: 0, max: 23 }
    description: "Local 24-hour clock hour (0-23)."

  - name: weather_code
    type: int16
    nullable: true
    bounds: { min: 0, max: 99 }
    description: "WMO weather interpretation code."

  - name: temp
    type: float64
    nullable: false
    unit: "celsius"
    bounds: { min: -20.0, max: 55.0 }
    description: "Air temperature at 2m height (physical bounds for VN/ASEAN)."

  - name: feelslike
    type: float64
    nullable: true
    unit: "celsius"
    bounds: { min: -25.0, max: 65.0 }
    description: "Apparent / feels-like temperature."

  - name: humidity
    type: float64
    nullable: true
    unit: "percent"
    bounds: { min: 0.0, max: 100.0 }
    description: "Relative humidity at 2m height."

  - name: precip
    type: float64
    nullable: true
    unit: "mm"
    bounds: { min: 0.0, max: 500.0 }
    description: "Total hourly precipitation (rain + showers)."

  - name: rain
    type: float64
    nullable: true
    unit: "mm"
    bounds: { min: 0.0, max: 500.0 }
    description: "Liquid rainfall component of hourly precipitation."

  - name: windspeed
    type: float64
    nullable: true
    unit: "km/h"
    bounds: { min: 0.0, max: 300.0 }
    description: "Wind speed at 10m height."

  - name: winddir
    type: float64
    nullable: true
    unit: "degrees"
    bounds: { min: 0.0, max: 360.0 }
    description: "Wind direction in meteorological degrees."

  - name: pressure
    type: float64
    nullable: true
    unit: "hPa"
    bounds: { min: 870.0, max: 1085.0 }
    description: "Mean sea-level atmospheric pressure."

  - name: cloudcover
    type: float64
    nullable: true
    unit: "percent"
    bounds: { min: 0.0, max: 100.0 }
    description: "Total cloud cover percentage."

  - name: uvindex
    type: float64
    nullable: true
    unit: "index"
    bounds: { min: 0.0, max: 20.0 }
    description: "UV radiation index."

  - name: ingested_at
    type: timestamptz
    nullable: false
    timezone: UTC
    description: "Timestamp when the record passed the Silver contract gate."

quality_rules:
  - name: unique_primary_key
    expression: "unique(source, location_slug, obs_timestamp_utc)"
    severity: fail_pipeline

  - name: valid_catalog_location
    expression: "location_slug IN config/locations.yaml"
    severity: quarantine_row

  - name: precip_non_negative_rain
    expression: "rain IS NULL OR precip IS NULL OR rain <= precip + 0.01"
    severity: quarantine_row

sla:
  freshness_hours: 26
  min_completeness_ratio: 0.98          # >= 98% of expected 24h rows per location/day
  max_quarantine_ratio: 0.05            # Fail batch if > 5% of rows violate contract

quarantine:
  bucket: quarantine
  path_template: "source={source}/location={location_slug}/dt={YYYY-MM-DD}/run_id={run_id}.json.gz"
  include_violation_reason: true
  audit_table: "meta.pipeline_runs"

evolution_policy:
  non_breaking:
    - "Adding a new nullable column"
    - "Relaxing physical bounds with documented justification"
  breaking:
    - "Removing or renaming an existing column"
    - "Changing data type or tightening nullable=true to nullable=false"
    - "Changing primary_key columns or measurement units"
  breaking_change_process: >
    Bump MAJOR version, notify downstream dbt/BI/API consumers via PR,
    and keep backward compatibility for at least 1 release cycle.
```

---

## 5. Tài liệu liên quan

- Kiến trúc Medallion Lakehouse & Data Warehouse: **[docs/project-overview.md](../docs/project-overview.md)**
- Quy chuẩn Git Branching & Pull Request: **[docs/conventions/git-branching.md](../docs/conventions/git-branching.md)**
- Danh mục 25 địa điểm hợp lệ: **[config/locations.yaml](../config/locations.yaml)**
- Schema bảng `raw.*` và `meta.pipeline_runs`: **[02_create_raw_and_meta_tables.sql](../infra/postgres/init/02_create_raw_and_meta_tables.sql)**
