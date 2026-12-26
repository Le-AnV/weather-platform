from collections import defaultdict
from datetime import datetime

from flask import Flask, render_template
from sqlalchemy import create_engine, text

from .config import Config

ICON_MAP = {
    "clear-day": "wi-day-sunny",
    "clear-night": "wi-night-clear",
    "partly-cloudy-day": "wi-day-cloudy",
    "partly-cloudy-night": "wi-night-alt-cloudy",
    "cloudy": "wi-cloudy",
    "rain": "wi-rain",
    "snow": "wi-snow",
    "fog": "wi-fog",
    "wind": "wi-strong-wind",
    "thunder-rain": "wi-thunderstorm",
}


def _icon_class(icon_name: str | None) -> str:
    if not icon_name:
        return "wi-day-sunny-overcast"
    return ICON_MAP.get(icon_name, "wi-day-sunny-overcast")


def create_app() -> Flask:
    app = Flask(__name__, template_folder="templates", static_folder="static")
    app.config.from_object(Config)

    engine = create_engine(app.config["SQLALCHEMY_DATABASE_URI"], pool_pre_ping=True)

    @app.route("/")
    def index():
        daily_cards = []
        selected_location = None
        error_message = None

        try:
            with engine.connect() as connection:
                location_query = text(
                    """
                    SELECT l.location_id, l.address, l.resolved_city, l.resolved_country
                    FROM dim_location AS l
                    JOIN fact_weather_daily AS fwd ON fwd.location_id = l.location_id
                    GROUP BY l.location_id, l.address, l.resolved_city, l.resolved_country
                    ORDER BY MAX(fwd.date_id) DESC
                    LIMIT 1
                    """
                )
                location_row = connection.execute(location_query).mappings().first()

                if location_row is None:
                    return render_template(
                        "index.html",
                        daily_cards=[],
                        location_name="Chưa có dữ liệu",
                        error_message="Database chưa có dữ liệu thời tiết.",
                    )

                selected_location = {
                    "location_id": location_row["location_id"],
                    "address": location_row["address"],
                    "resolved_city": location_row["resolved_city"],
                    "resolved_country": location_row["resolved_country"],
                }

                daily_query = text(
                    """
                    SELECT
                        dd.date_id,
                        dd.day_name,
                        dd.day,
                        dd.month,
                        dd.year,
                        fwd.conditions,
                        fwd.description,
                        fwd.icon,
                        fwd.temp,
                        fwd.tempmax,
                        fwd.tempmin,
                        fwd.feelslike,
                        fwd.humidity,
                        fwd.precip,
                        fwd.windspeed,
                        fwd.winddir,
                        fwd.cloudcover,
                        fwd.pressure,
                        fwd.visibility
                    FROM fact_weather_daily AS fwd
                    JOIN dim_date AS dd ON dd.date_id = fwd.date_id
                    WHERE fwd.location_id = :location_id
                    ORDER BY dd.date_id
                    """
                )

                hourly_query = text(
                    """
                    SELECT
                        fwh.date_id,
                        dt.time_string,
                        dt.part_of_date,
                        fwh.icon,
                        fwh.conditions,
                        fwh.temp,
                        fwh.feelslike,
                        fwh.humidity,
                        fwh.precip,
                        fwh.windspeed,
                        fwh.winddir,
                        fwh.cloudcover,
                        fwh.pressure,
                        fwh.visibility
                    FROM fact_weather_hourly AS fwh
                    JOIN dim_time AS dt ON dt.time_id = fwh.time_id
                    WHERE fwh.location_id = :location_id
                    ORDER BY fwh.date_id, dt.time_string
                    """
                )

                daily_rows = connection.execute(
                    daily_query, {"location_id": selected_location["location_id"]}
                ).mappings()
                hourly_rows = connection.execute(
                    hourly_query, {"location_id": selected_location["location_id"]}
                ).mappings()

                hourly_by_date = defaultdict(list)
                for row in hourly_rows:
                    hourly_by_date[row["date_id"]].append(
                        {
                            "time_string": row["time_string"].strftime("%H:%M"),
                            "part_of_date": row["part_of_date"],
                            "icon_class": _icon_class(row["icon"]),
                            "conditions": row["conditions"],
                            "temp": row["temp"],
                            "feelslike": row["feelslike"],
                            "humidity": row["humidity"],
                            "precip": row["precip"],
                            "windspeed": row["windspeed"],
                            "winddir": row["winddir"],
                            "cloudcover": row["cloudcover"],
                            "pressure": row["pressure"],
                            "visibility": row["visibility"],
                        }
                    )

                for row in daily_rows:
                    date_obj = datetime(row["year"], row["month"], row["day"])
                    daily_cards.append(
                        {
                            "date_id": row["date_id"],
                            "day_name": row["day_name"],
                            "date_label": date_obj.strftime("%d-%m-%Y"),
                            "icon_class": _icon_class(row["icon"]),
                            "conditions": row["conditions"],
                            "description": row["description"],
                            "temp": row["temp"],
                            "tempmax": row["tempmax"],
                            "tempmin": row["tempmin"],
                            "feelslike": row["feelslike"],
                            "humidity": row["humidity"],
                            "precip": row["precip"],
                            "windspeed": row["windspeed"],
                            "winddir": row["winddir"],
                            "cloudcover": row["cloudcover"],
                            "pressure": row["pressure"],
                            "visibility": row["visibility"],
                            "hourly_data": hourly_by_date[row["date_id"]],
                        }
                    )

        except Exception:
            error_message = "Không thể kết nối database. Vui lòng kiểm tra thông tin trong file api/.env"

        location_name = "Chưa xác định"
        if selected_location:
            location_name = (
                selected_location["resolved_city"]
                or selected_location["resolved_country"]
                or selected_location["address"]
            )

        return render_template(
            "index.html",
            daily_cards=daily_cards,
            location_name=location_name,
            error_message=error_message,
        )

    return app


app = create_app()

if __name__ == "__main__":
    app.run(debug=True)
