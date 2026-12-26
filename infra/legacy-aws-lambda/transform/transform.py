# Thư viện chuẩn
import json
import os
import boto3
import urllib.parse
import pandas as pd

from parse_json import parse_weather_json_to_dfs  # type: ignore
from clean_data import clean_flow  # type: ignore

# Khởi tạo S3 client
s3 = boto3.client("s3")

# Lấy thư mục đầu ra từ biến môi trường
PROCESSED_PREFIX = os.getenv("PROCESSED_PREFIX", "processed/")


# Đọc file JSON từ S3
def read_json_from_s3(bucket: str, key: str) -> dict:
    obj = s3.get_object(Bucket=bucket, Key=key)
    content = obj["Body"].read().decode("utf-8")
    return json.loads(content)


# Ghi DataFrame ra file CSV trên S3
def write_df_to_s3_csv(df: pd.DataFrame, bucket: str, key: str) -> None:
    csv_content = df.to_csv(index=False)
    s3.put_object(
        Bucket=bucket, Key=key, Body=csv_content.encode("utf-8"), ContentType="text/csv"
    )


# Trích xuất ngày từ đường dẫn file (raw/2026-04-19.json -> 2026-04-19)
def extract_date_from_raw_key(raw_key: str) -> str:
    """
    raw/2026-04-19.json -> 2026-04-19
    """
    filename = raw_key.replace("raw/", "")
    date_str = filename.replace(".json", "")
    return date_str


# Hàm xử lý chính của Lambda
def lambda_handler(event, context):
    try:
        # Lấy thông tin file từ S3 trigger event
        record = event["Records"][0]

        bucket = record["s3"]["bucket"]["name"]
        raw_key = urllib.parse.unquote_plus(record["s3"]["object"]["key"])

        print(f"[Trigger] Detected new file: s3://{bucket}/{raw_key}")

        # Chỉ xử lý file JSON trong thư mục raw/
        if not raw_key.startswith("raw/"):
            print("[Skip] Not raw/ prefix")
            return {"status": "skipped", "reason": "not raw"}

        if not raw_key.endswith(".json"):
            print("[Skip] Not json file")
            return {"status": "skipped", "reason": "not json"}

        # Trích xuất ngày để tạo folder phân vùng
        date_str = extract_date_from_raw_key(raw_key)
        processed_folder = f"{PROCESSED_PREFIX}date={date_str}/"

        print(f"[Partition] Output folder: {processed_folder}")

        # 1) Đọc file JSON từ S3
        raw_json = read_json_from_s3(bucket=bucket, key=raw_key)
        print("[Read] JSON loaded")

        # 2) Chuyển đổi JSON thành DataFrame
        parsed_dfs = parse_weather_json_to_dfs(raw_json)
        print(f"[Parse] Parsed tables: {list(parsed_dfs.keys())}")

        # 3) Làm sạch dữ liệu
        cleaned_dfs = clean_flow(parsed_dfs)
        print(f"[Clean] Cleaned tables: {list(cleaned_dfs.keys())}")

        # 4) Ghi kết quả ra S3
        # Lưu từng bảng dữ liệu thành file CSV
        for table_name, df in cleaned_dfs.items():
            if df is None or df.empty:
                print(f"[Write] Skip empty: {table_name}")
                continue

            processed_key = f"{processed_folder}{table_name}.csv"
            write_df_to_s3_csv(df, bucket=bucket, key=processed_key)

            print(f"[Write] Saved {table_name} -> s3://{bucket}/{processed_key}")

        print("[SUCCESS] Transform completed")

        return {
            "status": "success",
            "raw_file": raw_key,
            "processed_folder": processed_folder,
        }

    except Exception as e:
        print("[ERROR] Transform failed:", str(e))
        raise
