# Thư viện chuẩn
import os
import json
import boto3
import requests

from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

# Khởi tạo S3 client để tương tác với AWS S3
s3 = boto3.client("s3")

# Lấy API key và URL từ biến môi trường
API_KEY = os.getenv("VISUALCROSSING_API_KEY")
API_BASE_URL = os.getenv("API_BASE_URL")
S3_BUCKET = os.getenv("S3_BUCKET")


# Xây dựng URL API để lấy dữ liệu thời tiết
def build_api_url(date: str, city: str = "Ho Chi Minh") -> str:
    return f"{API_BASE_URL}/{city}/{date}?key={API_KEY}&unitGroup=metric&include=hours&contentType=json"


# Gọi API và lấy dữ liệu thời tiết
def fetch_weather_data(api_url: str) -> dict:
    response = requests.get(api_url, timeout=10)
    response.raise_for_status()
    return response.json()


# Lấy ngày hôm qua theo giờ Việt Nam
def get_yesterday(days_back: int = 1) -> str:
    vn_time = datetime.now(ZoneInfo("Asia/Ho_Chi_Minh"))
    target_date = vn_time - timedelta(days=days_back)
    return target_date.strftime("%Y-%m-%d")


# Lưu dữ liệu JSON lên S3
def save_to_s3(data: dict, date: str):
    key = f"raw/{date}.json"

    s3.put_object(
        Bucket=S3_BUCKET, Key=key, Body=json.dumps(data), ContentType="application/json"
    )

    print(f"Saved to S3: {key}")


# Hàm xử lý chính của Lambda
def lambda_handler(event, context):

    # Kiểm tra API key có tồn tại không
    if not API_KEY:
        raise ValueError("Missing API key")

    # Lấy ngày từ event hoặc mặc định lấy ngày hôm qua
    date = event.get("date", get_yesterday())

    print("Processing date (VN):", date)

    try:
        # Lấy dữ liệu từ API
        api_url = build_api_url(date=date)
        data = fetch_weather_data(api_url)
        # Lưu dữ liệu lên S3
        save_to_s3(data, date)

        return {"statusCode": 200, "body": f"Success for: {date}"}

    except Exception as e:
        print("Error:", str(e))
        raise
