# Weather Platform

Dự án ETL + Dashboard thời tiết sử dụng AWS Lambda, S3, PostgreSQL và Flask.

## 📁 Cấu Trúc Dự Án

```
weather_platform/
│
├── src/                          # Source code chính
│   └── api/
│       ├── __init__.py
│       ├── app.py               # Flask application entry point
│       ├── config.py            # Configuration settings
│       ├── routes/              # API routes (mở rộng trong tương lai)
│       │   ├── __init__.py
│       │   └── weather.py       # Weather routes
│       ├── static/              # CSS, JS, images
│       └── templates/           # HTML templates
│
├── infra/                        # Infrastructure & ETL
│   └── lambda/
│       ├── extract/             # Lambda: Extract weather data từ API
│       │   ├── extract.py
│       │   └── requirements.txt
│       ├── transform/           # Lambda: Transform & clean data
│       │   ├── transform.py
│       │   └── requirements.txt
│       └── load/                # Lambda: Load data vào PostgreSQL
│           ├── load.py
│           └── requirements.txt
│
├── app/                          # Legacy app folder (giữ để tương thích)
│   ├── api/
│   │   └── .env                 # Environment variables
│   ├── Dockerfile
│   └── requirements.txt
│
├── docs/                         # Documentation
│   └── plan.txt
│
├── .env                          # Root environment variables (nếu cần)
├── .gitignore
├── requirements.txt              # Root Python dependencies
└── README.md
```

## 🚀 Cách Chạy

### Cài đặt dependencies

```bash
cd src/api
pip install -r requirements.txt
```

### Chạy Flask app

```bash
python app.py
```

### Deploy Lambda functions

- **Extract**: `infra/lambda/extract/` → S3 trigger
- **Transform**: `infra/lambda/transform/` → S3 trigger
- **Load**: `infra/lambda/load/` → S3 trigger

## 🔧 Biến Môi Trường

Xem `app/api/.env` để cấu hình:

- `DB_HOST`, `DB_USER`, `DB_PASSWORD`, `DB_NAME`
- `DB_PORT`
- `VISUALCROSSING_API_KEY`
- `API_BASE_URL`
- `S3_BUCKET`
- `PROCESSED_PREFIX`

## 📋 Tính Năng

- **Extract**: Lấy dữ liệu thời tiết từ Visual Crossing API
- **Transform**: Xử lý, làm sạch và chuyển đổi dữ liệu
- **Load**: Tải dữ liệu vào PostgreSQL (Star Schema)
- **Dashboard**: Hiển thị dữ liệu thời tiết trên web interface

## 🔄 Quy Trình ETL

1. **Extract** → Lưu dữ liệu raw vào S3 (`raw/`)
2. **Transform** → Xử lý và lưu vào S3 (`processed/date=YYYY-MM-DD/`)
3. **Load** → Tải vào PostgreSQL (Dim tables + Fact tables)
4. **Display** → Flask app lấy từ DB hiển thị trên dashboard

## 📚 Công Nghệ

- **Backend**: Flask, SQLAlchemy
- **ETL**: AWS Lambda
- **Data Storage**: AWS S3, PostgreSQL
- **Frontend**: Flask templates, Jinja2
