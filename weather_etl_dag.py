from airflow.decorators import dag, task
from datetime import datetime, timedelta
import requests
import logging

default_args = {
    "owner": "prakash",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

CITIES = {
    "Bengaluru": {"latitude": 12.97, "longitude": 77.59},
    "Mumbai":    {"latitude": 19.07, "longitude": 72.87},
    "Delhi":     {"latitude": 28.61, "longitude": 77.20},
    "Chennai":   {"latitude": 13.08, "longitude": 80.27},
    "Hyderabad": {"latitude": 17.38, "longitude": 78.48},
}

@dag(
    dag_id       = "weather_etl_dag",
    description  = "Fetch and log weather data daily",
    schedule     = "@daily",
    start_date   = datetime(2026, 4, 1),
    catchup      = False,
    default_args = default_args,
    tags         = ["weather", "etl"],
)
def weather_etl_dag():

    @task()
    def fetch_weather() -> list:
        results = []
        for city, coords in CITIES.items():
            try:
                url = "https://api.open-meteo.com/v1/forecast"
                params = {
                    "latitude": coords["latitude"],
                    "longitude": coords["longitude"],
                    "current_weather": True,
                }
                r = requests.get(url, params=params, timeout=10)
                if r.status_code == 200:
                    w = r.json()["current_weather"]
                    results.append({
                        "city": city,
                        "temperature": round(w["temperature"], 1),
                        "windspeed": round(w["windspeed"], 1),
                        "fetched_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    })
                    logging.info(f"✅ Fetched: {city} → {w['temperature']}°C")
            except Exception as e:
                logging.error(f"❌ Error {city}: {e}")
        return results

    @task()
    def validate_and_log(data: list) -> list:
        clean = []
        for r in data:
            if -50 <= r["temperature"] <= 60 and 0 <= r["windspeed"] <= 300:
                clean.append(r)
                logging.info(f"✅ Valid: {r['city']} → {r['temperature']}°C")
            else:
                logging.warning(f"⚠️ Rejected: {r['city']}")
        logging.info(f"Total valid: {len(clean)}/{len(data)}")
        return clean

    @task()
    def summarize(data: list) -> None:
        logging.info("═══════ Weather Summary ═══════")
        for r in data:
            logging.info(f"🌤️  {r['city']}: {r['temperature']}°C | 💨 {r['windspeed']} km/h")
        if data:
            avg = sum(r["temperature"] for r in data) / len(data)
            hottest = max(data, key=lambda x: x["temperature"])
            logging.info(f"🌡️  Average temp: {round(avg, 1)}°C")
            logging.info(f"🔥 Hottest city: {hottest['city']} at {hottest['temperature']}°C")
        logging.info("═══════════════════════════════")

    raw   = fetch_weather()
    clean = validate_and_log(raw)
    summarize(clean)

weather_etl_dag()
