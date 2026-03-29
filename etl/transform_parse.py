import pandas as pd

# -------------------------------------------------------
#         TRANSFORM JSON INTO DATAFRAME (PARSE)
# -------------------------------------------------------


def extract_metadata(raw_json: dict) -> pd.DataFrame:
    """Extract top-level scalar metadata (exclude nested dict/list)."""

    metadata = {
        key: value
        for key, value in raw_json.items()
        if not isinstance(value, (dict, list))
    }

    return pd.json_normalize(metadata)


def extract_stations(raw_json: dict) -> pd.DataFrame:
    """Extract station information into a flat DataFrame."""

    stations_dict = raw_json.get("stations", {})

    stations_df = pd.json_normalize(list(stations_dict.values()))
    return stations_df


def extract_day_summary(
    raw_json: dict, day_index: int = 0
) -> tuple[dict, pd.DataFrame]:
    """Extract daily summary info (exclude hourly data)."""

    day_data = raw_json["days"][day_index]

    day_summary_df = pd.json_normalize(day_data).drop(
        columns=["hours"], errors="ignore"
    )
    return day_data, day_summary_df


def extract_hourly_data(day_data: dict) -> pd.DataFrame:
    """Extract hourly weather data from a day object."""

    hourly_list = day_data.get("hours", [])
    hourly_df = pd.json_normalize(hourly_list)

    return hourly_df
