"""REST API ingestor for Open-Meteo logistics weather enrichment."""
from typing import Any
import requests

from src.ingestion.csv_ingestor import get_pg_connection, upsert_rows_sqlite_or_pg

OPEN_METEO_URL = "https://api.open-meteo.com/v1/forecast"

HUB_COORDINATES = {
    "Sao Paulo": (-23.5505, -46.6333),
    "Rio de Janeiro": (-22.9068, -43.1729),
    "Belo Horizonte": (-19.9167, -43.9345),
}


def fetch_city_weather(city: str, lat: float, lon: float, timeout: int = 15) -> list[dict[str, Any]]:
    params = {
        "latitude": lat,
        "longitude": lon,
        "daily": "temperature_2m_max,precipitation_sum",
        "timezone": "America/Sao_Paulo",
        "past_days": 3,
    }
    resp = requests.get(OPEN_METEO_URL, params=params, timeout=timeout)
    resp.raise_for_status()
    payload = resp.json()
    return parse_open_meteo_payload(city, payload)


def parse_open_meteo_payload(city: str, payload: dict[str, Any]) -> list[dict[str, Any]]:
    daily = payload.get("daily", {})
    dates = daily.get("time", [])
    temps = daily.get("temperature_2m_max", [])
    precips = daily.get("precipitation_sum", [])
    records = []
    for d, t, p in zip(dates, temps, precips):
        records.append({
            "observation_date": d,
            "city": city,
            "temperature_max_c": float(t) if t is not None else None,
            "precipitation_mm": float(p) if p is not None else 0.0,
        })
    return records


def ingest_weather_to_warehouse(conn=None) -> int:
    """Fetch weather forecasts for Brazilian logistics hubs and upsert into raw.raw_weather_api."""
    all_rows: list[dict[str, Any]] = []
    for city, (lat, lon) in HUB_COORDINATES.items():
        all_rows.extend(fetch_city_weather(city, lat, lon))

    close_conn = conn is None
    if conn is None:
        conn = get_pg_connection("warehouse")
    try:
        return upsert_rows_sqlite_or_pg(
            conn,
            "raw.raw_weather_api",
            all_rows,
            ["observation_date", "city"],
        )
    finally:
        if close_conn:
            conn.close()


if __name__ == "__main__":
    loaded = ingest_weather_to_warehouse()
    print(f"Upserted {loaded} Open-Meteo weather rows into raw.raw_weather_api")
