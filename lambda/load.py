# Thư viện chuẩn
import os
import boto3
import pandas as pd
import psycopg2
from psycopg2 import extras
from io import StringIO
import urllib.parse

# Khởi tạo S3 client
s3 = boto3.client("s3")

# ==========================
# BIẾN MÔI TRƯỜNG - KẾT NỐI DATABASE
# ==========================
# Lấy thông tin kết nối PostgreSQL từ biến môi trường
DB_HOST = os.environ["DB_HOST"]
DB_NAME = os.environ["DB_NAME"]
DB_USER = os.environ["DB_USER"]
DB_PASSWORD = os.environ["DB_PASSWORD"]
DB_PORT = os.environ.get("DB_PORT", "5432")


# ==========================
# HỖ TRỢ CHUYỂN ĐỔI AN TOÀN
# ==========================
# Chuyển đổi giá trị thành float, xử lý None và NaN
def safe_float(val):
    if val is None or pd.isna(val) or val == "":
        return None
    try:
        return float(val)
    except Exception:
        return None


# Chuyển đổi giá trị thành string, xử lý None và NaN
def safe_str(val):
    if val is None or pd.isna(val) or val == "":
        return None
    return str(val).strip()


# ==========================
# CHUẨN HÓA DỮ LIỆU THỜI TIẾT
# ==========================
# Lấy điều kiện thời tiết (chỉ token đầu tiên trước dấu phẩy)
def normalize_conditions(val: str):
    if val is None or pd.isna(val) or val == "":
        return None

    s = str(val).strip()
    s = " ".join(s.split())

    if "," in s:
        s = s.split(",")[0].strip()

    return s


# Chuẩn hóa icon thời tiết
def normalize_icon(val: str):
    if val is None or pd.isna(val) or val == "":
        return None
    return str(val).strip()


# Chuẩn hóa mô tả thời tiết
def normalize_description(val: str):
    if val is None or pd.isna(val) or val == "":
        return None
    return str(val).strip()


# ==========================
# HỖ TRỢ XỬ LÝ THỜI GIAN
# ==========================
# Trích xuất và chuẩn hóa thời gian (định dạng HH:MM:SS)
def normalize_time_only(time_str: str):
    if time_str is None or pd.isna(time_str) or time_str == "":
        return None

    try:
        s = str(time_str).strip()

        if "T" in s:
            s = s.split("T")[1]

        if "+" in s:
            s = s.split("+")[0]
        if "Z" in s:
            s = s.replace("Z", "")

        parts = s.split(":")
        hour = parts[0]
        minute = parts[1] if len(parts) > 1 else "00"
        second = parts[2] if len(parts) > 2 else "00"

        if "." in second:
            second = second.split(".")[0]

        return f"{hour}:{minute}:{second}"
    except Exception:
        return None


# Trích xuất giờ từ chuỗi datetime
def extract_hour(datetime_str: str) -> int:
    if datetime_str is None or pd.isna(datetime_str) or datetime_str == "":
        return None  # type: ignore
    return int(str(datetime_str).split(":")[0])


# Tạo chuỗi thời gian định dạng từ giờ (VD: 14:00:00)
def make_time_string(hour: int) -> str:
    return f"{hour:02d}:00:00"


# Xác định phần của ngày (sáng, chiều, tối, đêm) dựa trên giờ
def get_part_of_date(hour: int) -> str:
    if hour is None:
        return "night"

    if 0 <= hour <= 5:
        return "night"
    if 6 <= hour <= 11:
        return "morning"
    if 12 <= hour <= 17:
        return "afternoon"
    return "evening"


# ==========================
# HỖ TRỢ S3
# ==========================
# Đọc file CSV từ S3
def read_csv_from_s3(bucket: str, key: str) -> pd.DataFrame:
    obj = s3.get_object(Bucket=bucket, Key=key)
    content = obj["Body"].read().decode("utf-8")
    return pd.read_csv(StringIO(content))


# Kiểm tra file có tồn tại trên S3 không
def check_s3_file_exists(bucket: str, key: str) -> bool:
    try:
        s3.head_object(Bucket=bucket, Key=key)
        return True
    except Exception:
        return False


# Lấy thư mục phân vùng từ đường dẫn file
def get_partition_folder(key: str) -> str:
    return "/".join(key.split("/")[:-1]) + "/"


# Trích xuất ngày từ đường dẫn thư mục (VD: date=2026-04-19)
def extract_date_from_folder(folder: str) -> str:
    if "date=" not in folder:
        raise ValueError("Cannot detect partition date from folder path")

    start = folder.index("date=") + len("date=")
    end = folder.find("/", start)
    if end == -1:
        end = len(folder)

    return folder[start:end]


# Tạo date_id từ chuỗi ngày (VD: 2026-04-19 -> 20260419)
def make_date_id(date_str: str) -> int:
    return int(date_str.replace("-", ""))


# ==========================
# KẾT NỐI DATABASE
# ==========================
# Tạo kết nối PostgreSQL
def get_connection():
    return psycopg2.connect(
        host=DB_HOST, dbname=DB_NAME, user=DB_USER, password=DB_PASSWORD, port=DB_PORT
    )


# ==========================
# CẬP NHẬT BẢNG CHIỀU
# ==========================
# Thêm hoặc cập nhật bảng dim_location (vị trí địa lý)
def upsert_dim_location(cursor, df_meta: pd.DataFrame) -> int:
    if df_meta.empty:
        raise ValueError("metadata.csv is empty")

    row = df_meta.iloc[0]
    resolved_address = safe_str(row.get("resolvedAddress"))

    resolved_city = None
    resolved_country = None

    if resolved_address:
        parts = [p.strip() for p in resolved_address.split(",") if p.strip()]
        if len(parts) >= 2:
            resolved_city = parts[-2]
            resolved_country = parts[-1]
        elif len(parts) == 1:
            resolved_city = parts[0]

    query = """
        INSERT INTO dim_location (
            latitude, longitude, address,
            resolved_city, resolved_country,
            timezone, tzoffset
        )
        VALUES (%s, %s, %s, %s, %s, %s, %s)
        ON CONFLICT (address)
        DO UPDATE SET
            latitude = EXCLUDED.latitude,
            longitude = EXCLUDED.longitude,
            resolved_city = EXCLUDED.resolved_city,
            resolved_country = EXCLUDED.resolved_country,
            timezone = EXCLUDED.timezone,
            tzoffset = EXCLUDED.tzoffset
        RETURNING location_id;
    """

    cursor.execute(
        query,
        (
            safe_float(row.get("latitude")),
            safe_float(row.get("longitude")),
            safe_str(row.get("address")),
            resolved_city,
            resolved_country,
            safe_str(row.get("timezone")),
            safe_float(row.get("tzoffset")),
        ),
    )

    return cursor.fetchone()[0]


# Thêm hoặc cập nhật bảng dim_date (thông tin ngày)
def upsert_dim_date(cursor, date_str: str):
    date_id = make_date_id(date_str)
    dt = pd.Timestamp(date_str)

    query = """
        INSERT INTO dim_date (date_id, year, month, day, day_name)
        VALUES (%s, %s, %s, %s, %s)
        ON CONFLICT (date_id) DO NOTHING;
    """

    cursor.execute(
        query, (date_id, int(dt.year), int(dt.month), int(dt.day), dt.day_name())
    )


# Thêm hoặc cập nhật bảng dim_time (thông tin thời gian)
def upsert_dim_time(cursor, df_hourly: pd.DataFrame):
    if "datetime" not in df_hourly.columns:
        raise ValueError("Hourly missing datetime column")

    hours = df_hourly["datetime"].dropna().apply(extract_hour).dropna().unique()

    rows = []
    for h in sorted(hours):
        h = int(h)
        rows.append((h, make_time_string(h), get_part_of_date(h)))

    if not rows:
        return

    query = """
        INSERT INTO dim_time (time_id, time_string, part_of_date)
        VALUES %s
        ON CONFLICT (time_id)
        DO UPDATE SET
            time_string = EXCLUDED.time_string,
            part_of_date = EXCLUDED.part_of_date;
    """

    extras.execute_values(cursor, query, rows)


# ==========================
# TẢI DỮ LIỆU FACT TABLES
# ==========================
# Tải dữ liệu thời tiết hàng ngày vào fact_weather_daily
def load_fact_daily(cursor, df_daily: pd.DataFrame, location_id: int, date_id: int):
    if df_daily.empty:
        raise ValueError("weather_daily.csv is empty")

    row = df_daily.iloc[0]
    row = row.where(pd.notnull(row), None)

    conditions_clean = normalize_conditions(row.get("conditions"))
    icon_clean = normalize_icon(row.get("icon"))
    desc_clean = normalize_description(row.get("description"))

    sunrise_time = normalize_time_only(row.get("sunrise"))
    sunset_time = normalize_time_only(row.get("sunset"))

    query = """
        INSERT INTO fact_weather_daily (
            location_id, date_id,
            conditions, icon, description,
            tempmax, tempmin, temp,
            feelslikemax, feelslikemin, feelslike,
            dew, humidity, precip, precipprob, precipcover,
            snow, snowdepth,
            windgust, windspeed, winddir,
            pressure, cloudcover, visibility,
            solarradiation, solarenergy,
            uvindex, severerisk,
            sunrise, sunset,
            moonphase
        )
        VALUES (
            %s, %s,
            %s, %s, %s,
            %s, %s, %s,
            %s, %s, %s,
            %s, %s, %s, %s, %s,
            %s, %s,
            %s, %s, %s,
            %s, %s, %s,
            %s, %s,
            %s, %s,
            %s, %s,
            %s
        )
        ON CONFLICT (location_id, date_id)
        DO UPDATE SET
            conditions = EXCLUDED.conditions,
            icon = EXCLUDED.icon,
            description = EXCLUDED.description,
            tempmax = EXCLUDED.tempmax,
            tempmin = EXCLUDED.tempmin,
            temp = EXCLUDED.temp,
            feelslikemax = EXCLUDED.feelslikemax,
            feelslikemin = EXCLUDED.feelslikemin,
            feelslike = EXCLUDED.feelslike,
            dew = EXCLUDED.dew,
            humidity = EXCLUDED.humidity,
            precip = EXCLUDED.precip,
            precipprob = EXCLUDED.precipprob,
            precipcover = EXCLUDED.precipcover,
            snow = EXCLUDED.snow,
            snowdepth = EXCLUDED.snowdepth,
            windgust = EXCLUDED.windgust,
            windspeed = EXCLUDED.windspeed,
            winddir = EXCLUDED.winddir,
            pressure = EXCLUDED.pressure,
            cloudcover = EXCLUDED.cloudcover,
            visibility = EXCLUDED.visibility,
            solarradiation = EXCLUDED.solarradiation,
            solarenergy = EXCLUDED.solarenergy,
            uvindex = EXCLUDED.uvindex,
            severerisk = EXCLUDED.severerisk,
            sunrise = EXCLUDED.sunrise,
            sunset = EXCLUDED.sunset,
            moonphase = EXCLUDED.moonphase;
    """

    cursor.execute(
        query,
        (
            location_id,
            date_id,
            conditions_clean,
            icon_clean,
            desc_clean,
            safe_float(row.get("tempmax")),
            safe_float(row.get("tempmin")),
            safe_float(row.get("temp")),
            safe_float(row.get("feelslikemax")),
            safe_float(row.get("feelslikemin")),
            safe_float(row.get("feelslike")),
            safe_float(row.get("dew")),
            safe_float(row.get("humidity")),
            safe_float(row.get("precip")),
            safe_float(row.get("precipprob")),
            safe_float(row.get("precipcover")),
            safe_float(row.get("snow")),
            safe_float(row.get("snowdepth")),
            safe_float(row.get("windgust")),
            safe_float(row.get("windspeed")),
            safe_float(row.get("winddir")),
            safe_float(row.get("pressure")),
            safe_float(row.get("cloudcover")),
            safe_float(row.get("visibility")),
            safe_float(row.get("solarradiation")),
            safe_float(row.get("solarenergy")),
            safe_float(row.get("uvindex")),
            safe_float(row.get("severerisk")),
            sunrise_time,
            sunset_time,
            safe_float(row.get("moonphase")),
        ),
    )


# Tải dữ liệu thời tiết hàng giờ vào fact_weather_hourly
def load_fact_hourly(cursor, df_hourly, location_id, date_id):
    rows = []

    for _, row in df_hourly.iterrows():
        row = row.where(pd.notnull(row), None)

        hour = extract_hour(row.get("datetime"))
        if hour is None:
            continue

        rows.append(
            (
                location_id,
                date_id,
                hour,
                normalize_conditions(row.get("conditions")),
                normalize_icon(row.get("icon")),
                safe_float(row.get("temp")),
                safe_float(row.get("feelslike")),
                safe_float(row.get("humidity")),
                safe_float(row.get("dew")),
                safe_float(row.get("precip")),
                safe_float(row.get("precipprob")),
                safe_float(row.get("snow")),
                safe_float(row.get("snowdepth")),
                safe_float(row.get("windgust")),
                safe_float(row.get("windspeed")),
                safe_float(row.get("winddir")),
                safe_float(row.get("pressure")),
                safe_float(row.get("visibility")),
                safe_float(row.get("cloudcover")),
                safe_float(row.get("solarradiation")),
                safe_float(row.get("solarenergy")),
                safe_float(row.get("uvindex")),
                safe_float(row.get("severerisk")),
            )
        )

    query = """
        INSERT INTO fact_weather_hourly (
            location_id, date_id, time_id,
            conditions, icon,
            temp, feelslike, humidity, dew,
            precip, precipprob,
            snow, snowdepth,
            windgust, windspeed, winddir,
            pressure, visibility, cloudcover,
            solarradiation, solarenergy,
            uvindex, severerisk
        )
        VALUES %s
        ON CONFLICT (location_id, date_id, time_id)
        DO NOTHING;
    """

    extras.execute_values(cursor, query, rows)


# ==========================
# HÀM XỬ LÝ CHÍNH LAMBDA
# ==========================
def lambda_handler(event, context):
    # Khởi tạo kết nối database
    conn = None

    try:
        print("[DEBUG] Incoming event:", event)

        # Kiểm tra event có Records không
        if "Records" not in event or not event["Records"]:
            return {"status": "failed", "reason": "Event missing Records"}

        # Lấy thông tin file từ S3 trigger event
        record = event["Records"][0]
        bucket = record["s3"]["bucket"]["name"].strip()
        key = urllib.parse.unquote_plus(record["s3"]["object"]["key"]).strip()

        print(f"[Trigger] File uploaded: s3://{bucket}/{key}")

        # Chỉ xử lý file CSV trong thư mục processed/
        if not key.startswith("processed/") or not key.endswith(".csv"):
            print("[SKIP] Not processed csv")
            return {"status": "skipped"}

        # Trích xuất thông tin phân vùng
        folder = get_partition_folder(key)
        date_str = extract_date_from_folder(folder)
        date_id = make_date_id(date_str)

        # Xác định đường dẫn các file CSV cần thiết
        metadata_key = f"{folder}metadata.csv"
        daily_key = f"{folder}weather_daily.csv"
        hourly_key = f"{folder}weather_hourly.csv"

        print(f"[Partition] folder={folder}")
        print(f"[Partition] date={date_str}")

        # Kiểm tra tất cả file có tồn tại không
        meta_ok = check_s3_file_exists(bucket, metadata_key)
        daily_ok = check_s3_file_exists(bucket, daily_key)
        hourly_ok = check_s3_file_exists(bucket, hourly_key)

        if not (meta_ok and daily_ok and hourly_ok):
            print("[WAIT] Missing required file(s). Skip.")
            return {"status": "skipped", "reason": "missing dataset"}

        # Đọc các file CSV từ S3
        print("[STEP] reading csv files from S3...")
        df_meta = read_csv_from_s3(bucket, metadata_key)
        df_daily = read_csv_from_s3(bucket, daily_key)
        df_hourly = read_csv_from_s3(bucket, hourly_key)

        # Kết nối đến database
        print("[STEP] connecting DB...")
        conn = get_connection()
        cursor = conn.cursor()

        # Cập nhật bảng chiều
        print("[DB] upsert dim_location...")
        location_id = upsert_dim_location(cursor, df_meta)

        print("[DB] upsert dim_date...")
        upsert_dim_date(cursor, date_str)

        print("[DB] upsert dim_time...")
        upsert_dim_time(cursor, df_hourly)

        # Tải dữ liệu vào bảng fact
        print("[DB] load fact_weather_daily...")
        load_fact_daily(cursor, df_daily, location_id, date_id)

        print("[DB] load fact_weather_hourly...")
        load_fact_hourly(cursor, df_hourly, location_id, date_id)

        # Commit dữ liệu vào database
        conn.commit()
        cursor.close()

        print("[SUCCESS] Load completed")

        return {
            "status": "success",
            "date": date_str,
            "location_id": location_id,
            "daily_rows": len(df_daily),
            "hourly_rows": len(df_hourly),
        }

    except Exception as e:
        # Rollback nếu có lỗi
        if conn:
            conn.rollback()
        print("[ERROR]", str(e))
        raise

    finally:
        # Đóng kết nối database
        if conn:
            conn.close()
            print("[DB] Connection closed")
