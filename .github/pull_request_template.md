<!--
  Tiêu đề PR phải tuân theo chuẩn Conventional Commits:
  <type>(<scope>): <imperative summary in lowercase, <= 72 chars>
  Ví dụ: feat(ingestion): implement open-meteo weather and air quality extractors
  Tham khảo đầy đủ: docs/conventions/git-branching.md
-->

## 1. Bối cảnh (Why)

<!-- Mô tả ngắn gọn lý do cần thay đổi, vấn đề đang giải quyết hoặc mục tiêu kỹ thuật của PR này. -->

- 

## 2. Thay đổi chính (What)

<!-- Liệt kê các thay đổi quan trọng theo từng nhóm thành phần (infra, core package, DAG, dbt, contracts, docs...). -->

- 

## 3. Cách kiểm chứng (How Tested)

<!-- Đánh dấu các kiểm tra đã chạy và ghi chú ngắn gọn kết quả thực tế (số lượng test pass, smoke test, ảnh chụp nếu có). -->

- [ ] `make lint` (`uv run ruff check .` & `uv run ruff format --check .`)
- [ ] `make test` (`uv run pytest -v`)
- [ ] `make validate-compose` (cấu hình mặc định & `--profile api`)
- [ ] `uv lock --check`
- [ ] Smoke test / kiểm thử thủ công trên local stack *(nếu áp dụng — ghi rõ kết quả bên dưới)*
- [ ] `dbt parse` / `dbt test` / `sqlfluff lint` *(áp dụng từ GĐ 3 trở đi)*

**Kết quả kiểm chứng bổ sung:**

- 

## 4. Ảnh hưởng tới Data Contract / Schema / Breaking Changes

<!-- Chọn một phương án và mô tả rõ cách migration / ảnh hưởng tới downstream (dbt, BI, API) nếu có. -->

- [ ] **Không có** thay đổi về Data Contract, Database Schema hay Breaking Change.
- [ ] **Non-breaking change** (ví dụ: thêm cột nullable, nới lỏng bounds, thêm bảng/mô hình mới).
- [ ] **Breaking change** *(bắt buộc cập nhật `contracts/`, tăng MAJOR version nếu áp dụng, gắn `!` / `BREAKING CHANGE:` trong commit và mô tả kế hoạch migration bên dưới)*.

**Chi tiết migration / ảnh hưởng (nếu có):**

- 

## 5. Checklist trước khi merge

- [ ] Tên branch tuân thủ quy chuẩn `<type>/<scope>-<short-kebab-description>` (không đặt theo `phase-*`, `sprint-*`, tên cá nhân).
- [ ] Các commit tuân thủ chuẩn **Conventional Commits** (`<type>(<scope>): <imperative summary>`) và được chia gọn (atomic commits).
- [ ] Không commit file bí mật, thông tin đăng nhập (`.env`, API keys, credentials) hoặc artifact sinh tự động.
- [ ] Đã cập nhật tài liệu liên quan (`README.md`, `docs/`, `contracts/`) nếu có thay đổi kiến trúc, cấu hình hoặc hợp đồng dữ liệu.
