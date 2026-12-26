"""Flask API configuration loaded from environment variables."""

import os
from pathlib import Path
from urllib.parse import quote_plus

from dotenv import load_dotenv

BASE_DIR = Path(__file__).resolve().parent
REPO_ROOT = BASE_DIR.parent.parent
ROOT_ENV_PATH = REPO_ROOT / ".env"
LOCAL_ENV_PATH = BASE_DIR / ".env"

# Load root .env first, then fall back to optional src/weather_api/.env without overriding.
load_dotenv(ROOT_ENV_PATH, override=False)
load_dotenv(LOCAL_ENV_PATH, override=False)


def _get_env(*names: str, default: str) -> str:
    """Return the first non-empty environment variable value, or default."""
    for name in names:
        value = os.getenv(name)
        if value is not None and value != "":
            return value
    return default


DB_USER = _get_env("DB_USER", "POSTGRES_USER", default="weather_admin")
DB_PASSWORD = _get_env("DB_PASSWORD", "POSTGRES_PASSWORD", default="weather_secret")
DB_HOST = _get_env("DB_HOST", "POSTGRES_HOST", default="localhost")
DB_PORT = _get_env("DB_PORT", "POSTGRES_PORT", default="5432")
DB_NAME = _get_env("DB_NAME", "POSTGRES_DB", default="weather_dwh")
DB_SCHEMA = _get_env("DB_SCHEMA", default="marts")


class Config:
    """Application configuration."""

    DB_USER = DB_USER
    DB_PASSWORD = DB_PASSWORD
    DB_HOST = DB_HOST
    DB_PORT = DB_PORT
    DB_NAME = DB_NAME
    DB_SCHEMA = DB_SCHEMA
    SQLALCHEMY_DATABASE_URI = (
        f"postgresql+psycopg2://{quote_plus(DB_USER)}:{quote_plus(DB_PASSWORD)}"
        f"@{DB_HOST}:{DB_PORT}/{DB_NAME}"
    )
    SQLALCHEMY_TRACK_MODIFICATIONS = False
    SECRET_KEY = os.getenv("SECRET_KEY", "dev-secret-key-change-in-production")
    JSON_SORT_KEYS = False
