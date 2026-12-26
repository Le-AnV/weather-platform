# Quy chuẩn Git Branching, Commit & Pull Request

Tài liệu này quy định thống nhất cách đặt tên **Git branch**, viết **Commit message** và vận hành **Pull Request (PR)** cho dự án `weather-platform`, nhằm giữ lịch sử Git sạch sẽ, dễ truy vết theo chức năng kỹ thuật và chuẩn hóa theo phong cách làm việc của đội ngũ Data Engineering chuyên nghiệp.

---

## 1. Quy chuẩn đặt tên Branch

### 1.1 Cú pháp bắt buộc

```text
<type>/<scope>-<short-kebab-description>
```

Hoặc dạng rút gọn khi phạm vi đã hiển nhiên trong mô tả:

```text
<type>/<short-kebab-description>
```

**Quy tắc định dạng**:
- Toàn bộ sử dụng **chữ thường** (`a-z`, `0-9`), phân tách từ bằng **dấu gạch ngang `-`** (`kebab-case`).
- **Không** dùng dấu gạch dưới `_`, không viết hoa, không dùng dấu tiếng Việt, không dùng ký tự đặc biệt.
- Độ dài khuyến nghị **tối đa 50–60 ký tự**, đọc vào biết ngay **thay đổi kỹ thuật cụ thể là gì**.
- Mỗi branch chỉ phục vụ **một mục tiêu kỹ thuật độc lập** (Single Responsibility) để PR gọn, dễ review và dễ revert khi cần.

### 1.2 Bảng `type` chuẩn

| `type` | Mục đích sử dụng | Ví dụ |
|---|---|---|
| `feat` | Thêm tính năng, pipeline, dataset, model dbt hoặc thành phần hạ tầng mới | `feat/open-meteo-bronze-ingestion` |
| `fix` | Sửa lỗi logic, lỗi pipeline, lỗi dữ liệu hoặc lỗi cấu hình | `fix/open-meteo-rate-limit-retry` |
| `refactor` | Tái cấu trúc mã nguồn/thư mục nhưng không thay đổi hành vi nghiệp vụ | `refactor/storage-s3-path-builders` |
| `docs` | Viết mới hoặc cập nhật tài liệu kiến trúc, quy ước, README, ADR | `docs/architecture-and-git-conventions` |
| `chore` | Công việc bảo trì, nâng cấp dependency, dọn dẹp cấu hình phát triển | `chore/bump-polars-and-ruff-versions` |
| `test` | Bổ sung hoặc cải thiện unit test, integration test, fixture | `test/storage-quarantine-integration` |
| `ci` | Thiết lập hoặc chỉnh sửa GitHub Actions, linter pipeline, workflow tự động | `ci/github-actions-lint-and-dbt-test` |
| `perf` | Tối ưu hiệu năng truy vấn, tốc độ ETL, dung lượng Parquet/RAM | `perf/polars-lazy-silver-partitioning` |
| `build` | Thay đổi Dockerfile, `pyproject.toml`, quy trình build image/package | `build/airflow-custom-image-uv-cache` |

### 1.3 Bảng `scope` theo domain dự án

Sử dụng `scope` nhất quán giúp lọc lịch sử thay đổi theo từng phân hệ của Data Platform:

| `scope` | Phân hệ / Thư mục tương ứng |
|---|---|
| `infra` | `docker-compose.yml`, `infra/docker/`, `infra/postgres/`, `Makefile` |
| `ingestion` | Extractors API (Open-Meteo, Visual Crossing), retry/backfill trong `src/weather_platform/` |
| `lakehouse` | MinIO/S3 storage client, phân vùng `bronze`/`silver`/`quarantine`, Parquet, DuckDB |
| `warehouse` | PostgreSQL `weather_dwh` DDL, loader nạp `raw.*`, `meta.pipeline_runs` |
| `dbt` | Dự án Analytics Engineering trong `warehouse/dbt/` (staging, intermediate, marts, snapshots) |
| `airflow` | DAGs, Dynamic Task Mapping, Datasets, Cosmos trong `orchestration/airflow/` |
| `contracts` | Định nghĩa YAML Data Contracts trong `contracts/` và Pandera validation gate |
| `api` | Tầng Serving REST API & Web UI trong `src/weather_api/` |
| `bi` | Metabase / Apache Superset dashboards & cấu hình BI |
| `docs` | Tài liệu kỹ thuật trong `docs/` và `README.md` |
| `ci` | Workflows tự động hóa trong `.github/workflows/` và cấu hình SQLFluff/linters |

---

## 2. Anti-patterns (CẤM dùng)

### 2.1 Tại sao KHÔNG đặt tên branch theo tiến độ (`phase-1`, `phase-2`, `sprint-1`)?

Các tên branch kiểu `feat/phase-1`, `feat/phase-2-etl`, `sprint-2`, `dev-an`, `update-code`, `fix-bug` bị **CẤM** sử dụng trong dự án này vì 4 vấn đề nghiêm trọng trong kỹ thuật phần mềm & dữ liệu:

1. **Mù ngữ cảnh trên lịch sử Git**: Sau vài tuần nhìn lại `git log` hoặc danh sách PR, `feat/phase-2` hoàn toàn không cho biết branch đó làm ingestion Open-Meteo, thêm Pandera contract hay chạy backfill.
2. **Dễ sinh ra Mega-PR**: Gom cả một giai đoạn lớn vào một branch khiến PR lên tới hàng nghìn dòng code, không thể review kỹ chất lượng từng thành phần (ví dụ: trộn lẫn sửa DDL, viết extractor và cấu hình CI).
3. **Khó revert / cherry-pick cô lập**: Khi một thay đổi nhỏ gây lỗi (ví dụ: thay đổi partition Parquet), không thể revert gọn tính năng đó mà không kéo theo các phần khác của cả giai đoạn.
4. **Không phản ánh tư duy kỹ thuật chuyên nghiệp**: Trong môi trường doanh nghiệp (và khi nhà tuyển dụng xem lịch sử GitHub), branch name phải bám theo **khả năng kỹ thuật (capability)** chứ không bám theo số thứ tự bài tập hay tên cá nhân.

### 2.2 Bảng so sánh Sai vs. Đúng theo toàn bộ lộ trình dự án

| Sai (CẤM dùng) | Đúng (Tường minh theo chức năng kỹ thuật) | Ngữ cảnh trong dự án |
|---|---|---|
| `feat/phase-1` | `feat/airflow-minio-postgres-foundation` | *(Branch hiện tại)* Hạ tầng local Postgres 16 + MinIO + Airflow + core package |
| `feat/phase-2` | `feat/open-meteo-bronze-ingestion` | Extractor Open-Meteo (Weather + Forecast + AQI) ghi vào bucket `bronze` |
| `feat/phase-2-clean` | `feat/silver-parquet-pandera-contracts` | Data Contracts YAML + Pandera gate xuất Silver Parquet & định tuyến `quarantine` |
| `feat/phase-2-load` | `feat/raw-postgres-idempotent-loader` | Loader nạp idempotent từ `silver` Parquet vào `raw.*` + audit `meta.pipeline_runs` |
| `feat/phase-3-dbt` | `feat/dbt-star-schema-marts` | Xây dựng mô hình `staging` → `intermediate` → `marts` Star Schema bằng `dbt-core` |
| `feat/phase-3-airflow` | `feat/airflow-cosmos-orchestration` | DAG Dynamic Task Mapping + Datasets + `astronomer-cosmos` |
| `feat/phase-4-dashboard` | `feat/metabase-weather-dashboards` | Tích hợp Metabase & thiết kế các dashboard phân tích thời tiết/AQI |
| `feat/phase-5-ci` | `ci/github-actions-lint-and-dbt-test` | Thiết lập CI chạy Ruff, Pytest, SQLFluff, Compose validate & dbt test |
| `update-docs` | `docs/architecture-and-git-conventions` | Tài liệu kiến trúc Lakehouse + quy chuẩn Git & Data Contracts |
| `fix-bug` | `fix/open-meteo-rate-limit-retry` | Sửa lỗi 429 Too Many Requests khi backfill nhiều địa điểm liên tiếp |
| `dev-an` | `refactor/storage-s3-path-builders` | Tái cấu trúc hàm sinh đường dẫn Medallion trong `storage.py` |

---

## 3. Quy ước Conventional Commits

Mọi commit tuân theo chuẩn **[Conventional Commits v1.0.0](https://www.conventionalcommits.org/)**:

```text
<type>(<scope>): <imperative summary in lowercase, <= 72 chars>

[optional body explaining WHY the change was made, not just WHAT]

[optional footer, e.g. BREAKING CHANGE: ... or Refs: #12]
```

### Quy tắc viết commit chuẩn
- Sử dụng động từ ở **thể mệnh lệnh (imperative mood)**: `add`, `fix`, `refactor`, `enforce`, `migrate` (không viết `added`, `fixing`, `updates`).
- Không đặt dấu chấm `.` cuối dòng tiêu đề; giữ tiêu đề dưới **72 ký tự**.
- Dùng dấu `!` sau `<type>(<scope>)` hoặc footer `BREAKING CHANGE:` khi thay đổi phá vỡ tương thích ngược (ví dụ: đổi tên cột trong `contracts/gold/` hoặc thay đổi schema bảng `marts.*`).

### Ví dụ Commit chuẩn vs. Không đạt

```text
# ĐÚNG (rõ type, scope và mục đích kỹ thuật)
feat(infra): add docker compose stack for postgres, minio, and airflow
feat(contracts): enforce physical bounds for silver weather_hourly parquet
fix(ingestion): handle utc+8 timezone rollover for asean capital cities
refactor(warehouse): align marts star schema foreign keys on location_id
docs(conventions): define git branching and conventional commit standards
ci(dbt): run sqlfluff lint and dbt parse on pull requests

# ĐÚNG (có Breaking Change)
feat(contracts)!: rename wind_speed_kmh to windspeed in silver weather_hourly

BREAKING CHANGE: downstream dbt staging models must reference `windspeed`.

# SAI (mơ hồ, không theo chuẩn)
update code
fix bug phase 2
wip
final commit
```

---

## 4. Quy trình làm việc với `main`, Pull Request & Code Review

Dự án áp dụng mô hình **GitHub Flow (Trunk-Based rút gọn)**:

1. **Nhánh `main` luôn ở trạng thái sẵn sàng chạy được (always deployable / green)**:
   - Không push trực tiếp code tính năng lớn lên `main`; mọi thay đổi đi qua feature branch + Pull Request.
2. **Tạo branch mới từ `main` mới nhất**:
   ```bash
   git checkout main
   git pull origin main
   git checkout -b feat/open-meteo-bronze-ingestion
   ```
3. **Phát triển nhỏ gọn & tự kiểm tra (Self-Check) trước khi mở PR**:
   Chạy đầy đủ bộ kiểm tra tự động qua `Makefile`:
   ```bash
   make lint
   make test
   make validate-compose
   ```
   *(Từ Giai đoạn 3 trở đi bổ sung thêm `dbt parse` / `dbt test` và `sqlfluff lint`.)*
4. **Mở Pull Request rõ ràng**:
   - Tiêu đề PR tuân theo định dạng Conventional Commits (ví dụ: `feat(ingestion): implement open-meteo weather and air quality extractors`).
   - Mô tả PR sử dụng mẫu chuẩn tại **[.github/pull_request_template.md](../../.github/pull_request_template.md)** gồm 4 nội dung chính: **Bối cảnh (Why)**, **Thay đổi chính (What)**, **Cách kiểm chứng (How Tested)** và **Ảnh hưởng tới Data Contract / Schema (nếu có)**, kèm checklist trước khi merge.
5. **Merge & Dọn dẹp**:
   - Ưu tiên **Squash and Merge** cho feature branch để giữ lịch sử `main` tuyến tính, sạch sẽ (1 PR = 1 commit ý nghĩa).
   - Xóa branch sau khi merge thành công để tránh rác nhánh cũ.

---

## Tài liệu liên quan

- Tổng quan kiến trúc & lộ trình dự án: **[docs/project-overview.md](../project-overview.md)**
- Quy chuẩn Data Contracts: **[contracts/README.md](../../contracts/README.md)**
