#!/usr/bin/env python
"""
ETL: Open-Meteo (hourly) → PostgreSQL/MySQL

Usage:
  python etl_weather.py --city "Cairo" --country_code "EG" --hours 48 --timezone "Africa/Cairo"

Env (.env) variables override defaults:
  DB_URL=postgresql+psycopg2://user:pass@host:5432/weatherdb
  CITY=Cairo
  COUNTRY_CODE=EG
  HOURS=48
  TIMEZONE=Africa/Cairo
"""
from __future__ import annotations
import argparse
import logging
import os
from dataclasses import dataclass
from typing import Optional, Dict, Any, Tuple, List

import pandas as pd
import requests
from sqlalchemy import create_engine, text
from sqlalchemy.engine import Engine
from dotenv import load_dotenv

# ---------- Logging
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)

# ---------- Config dataclass
@dataclass
class Config:
    db_url: str
    city: str = "Cairo"
    country_code: Optional[str] = "EG"
    hours: int = 48
    timezone: str = "Africa/Cairo"

# ---------- Helpers
def get_env_config(args: argparse.Namespace) -> Config:
    load_dotenv()  # Load .env if present
    db_url = os.getenv("DB_URL")
    if not db_url:
        raise RuntimeError("DB_URL not set. Put it in .env or pass via environment.")

    city = args.city or os.getenv("CITY", "Cairo")
    country_code = args.country_code or os.getenv("COUNTRY_CODE", None)
    hours = int(args.hours or os.getenv("HOURS", 48))
    timezone = args.timezone or os.getenv("TIMEZONE", "Africa/Cairo")
    return Config(db_url=db_url, city=city, country_code=country_code, hours=hours, timezone=timezone)

def make_engine(db_url: str) -> Engine:
    eng = create_engine(db_url, pool_pre_ping=True)
    logging.info("Connected to DB with dialect=%s", eng.dialect.name)
    return eng

def init_schema(engine: Engine) -> None:
    """Creates tables if not existing using bare minimum DDL for both Postgres/MySQL."""
    if engine.dialect.name == "postgresql":
        ddl = """
        CREATE TABLE IF NOT EXISTS locations (
            id SERIAL PRIMARY KEY,
            city TEXT NOT NULL,
            country_code TEXT,
            latitude DOUBLE PRECISION NOT NULL,
            longitude DOUBLE PRECISION NOT NULL,
            elevation DOUBLE PRECISION,
            created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (city, country_code)
        );
        CREATE TABLE IF NOT EXISTS weather_hourly (
            id BIGSERIAL PRIMARY KEY,
            location_id INTEGER NOT NULL REFERENCES locations(id) ON DELETE CASCADE,
            timestamp_utc TIMESTAMPTZ NOT NULL,
            temperature_c DOUBLE PRECISION,
            humidity_pct DOUBLE PRECISION,
            wind_speed_ms DOUBLE PRECISION,
            retrieved_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
            UNIQUE (location_id, timestamp_utc)
        );
        """
    else:
        ddl = """
        CREATE TABLE IF NOT EXISTS locations (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            city VARCHAR(255) NOT NULL,
            country_code VARCHAR(8),
            latitude DOUBLE NOT NULL,
            longitude DOUBLE NOT NULL,
            elevation DOUBLE,
            created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY ux_city_country (city, country_code)
        );
        CREATE TABLE IF NOT EXISTS weather_hourly (
            id BIGINT AUTO_INCREMENT PRIMARY KEY,
            location_id BIGINT NOT NULL,
            timestamp_utc DATETIME NOT NULL,
            temperature_c DOUBLE,
            humidity_pct DOUBLE,
            wind_speed_ms DOUBLE,
            retrieved_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
            UNIQUE KEY ux_loc_ts (location_id, timestamp_utc),
            CONSTRAINT fk_weather_location FOREIGN KEY (location_id) REFERENCES locations(id) ON DELETE CASCADE
        );
        """
    with engine.begin() as conn:
        for stmt in ddl.strip().split(";"):
            s = stmt.strip()
            if s:
                conn.execute(text(s))

# ---------- Extract
def geocode_city(city: str, country_code: Optional[str] = None) -> Dict[str, Any]:
    # Open-Meteo geocoding
    url = "https://geocoding-api.open-meteo.com/v1/search"
    params = {"name": city, "count": 1}
    if country_code:
        params["language"] = "en"
        params["filter"] = f"countrycode={country_code}"
    r = requests.get(url, params=params, timeout=30)
    r.raise_for_status()
    data = r.json()
    if not data.get("results"):
        raise ValueError(f"Could not geocode city: {city} {country_code or ''}".strip())
    return data["results"][0]

def fetch_hourly_weather(lat: float, lon: float, hours: int, timezone: str) -> Dict[str, Any]:
    # Open-Meteo forecast API
    url = "https://api.open-meteo.com/v1/forecast"
    params = {
        "latitude": lat,
        "longitude": lon,
        "hourly": ["temperature_2m", "relative_humidity_2m", "wind_speed_10m"],
        "forecast_days": 7,  # get more than we need, we'll clip
        "timezone": timezone or "UTC",
    }
    r = requests.get(url, params=params, timeout=30)
    r.raise_for_status()
    return r.json()

# ---------- Transform
def transform_hourly(payload: Dict[str, Any], limit_hours: int) -> pd.DataFrame:
    hourly = payload.get("hourly", {})
    if not hourly:
        raise ValueError("No 'hourly' data found in API response.")

    df = pd.DataFrame(hourly)
    # Normalize columns
    df = df.rename(columns={
        "time": "timestamp_local",
        "temperature_2m": "temperature_c",
        "relative_humidity_2m": "humidity_pct",
        "wind_speed_10m": "wind_speed_ms",
    })
    # Parse datetimes
    df["timestamp_local"] = pd.to_datetime(df["timestamp_local"], utc=False, errors="coerce")
    # The API returns local times in the requested timezone; also keep UTC for DB uniqueness
    df["timestamp_utc"] = df["timestamp_local"].dt.tz_localize(None)  # store naive as UTC trusted per API tz
    # Clean
    df = df.dropna(subset=["timestamp_local"])  # drop bad timestamps
    # Clip to limit_hours most recent
    df = df.sort_values("timestamp_local").tail(limit_hours).reset_index(drop=True)
    # Handle missing numeric values: forward-fill then back-fill as a simple policy
    for col in ["temperature_c", "humidity_pct", "wind_speed_ms"]:
        if col in df.columns:
            df[col] = pd.to_numeric(df[col], errors="coerce")
    df[["temperature_c", "humidity_pct", "wind_speed_ms"]] = df[["temperature_c", "humidity_pct", "wind_speed_ms"]].fillna(method="ffill").fillna(method="bfill")
    return df[["timestamp_utc", "temperature_c", "humidity_pct", "wind_speed_ms"]]

# ---------- Load (with upsert)
def get_or_create_location(engine: Engine, city: str, country_code: Optional[str], lat: float, lon: float, elevation: Optional[float]) -> int:
    dialect = engine.dialect.name
    with engine.begin() as conn:
        # Try to find existing
        row = conn.execute(text("""
            SELECT id FROM locations WHERE city = :city AND (country_code = :cc OR (:cc IS NULL AND country_code IS NULL))
        """), {"city": city, "cc": country_code}).fetchone()
        if row:
            return int(row[0])
        # Insert new
        if dialect == "postgresql":
            res = conn.execute(text("""
                INSERT INTO locations (city, country_code, latitude, longitude, elevation)
                VALUES (:city, :cc, :lat, :lon, :elev)
                ON CONFLICT (city, country_code) DO UPDATE SET
                    latitude = EXCLUDED.latitude,
                    longitude = EXCLUDED.longitude,
                    elevation = EXCLUDED.elevation
                RETURNING id;
            """), {"city": city, "cc": country_code, "lat": lat, "lon": lon, "elev": elevation})
            return int(res.scalar())
        else:
            conn.execute(text("""
                INSERT INTO locations (city, country_code, latitude, longitude, elevation)
                VALUES (:city, :cc, :lat, :lon, :elev)
                ON DUPLICATE KEY UPDATE latitude=VALUES(latitude), longitude=VALUES(longitude), elevation=VALUES(elevation);
            """), {"city": city, "cc": country_code, "lat": lat, "lon": lon, "elev": elevation})
            row = conn.execute(text("""
                SELECT id FROM locations WHERE city = :city AND (country_code = :cc OR (:cc IS NULL AND country_code IS NULL))
            """), {"city": city, "cc": country_code}).fetchone()
            return int(row[0])

def upsert_weather(engine: Engine, location_id: int, df: pd.DataFrame) -> int:
    """Insert hourly rows with idempotency (unique on location_id, timestamp_utc). Returns inserted row count."""
    dialect = engine.dialect.name
    inserted = 0
    with engine.begin() as conn:
        for chunk_start in range(0, len(df), 500):
            chunk = df.iloc[chunk_start:chunk_start+500].copy()
            chunk["location_id"] = location_id
            # Build values list
            rows = chunk.to_dict("records")
            if not rows:
                continue
            if dialect == "postgresql":
                stmt = text("""
                    INSERT INTO weather_hourly (location_id, timestamp_utc, temperature_c, humidity_pct, wind_speed_ms)
                    VALUES """ + ",".join([f"(:loc{idx}, :ts{idx}, :t{idx}, :h{idx}, :w{idx})" for idx in range(len(rows))]) + """
                    ON CONFLICT (location_id, timestamp_utc) DO UPDATE SET
                        temperature_c = EXCLUDED.temperature_c,
                        humidity_pct = EXCLUDED.humidity_pct,
                        wind_speed_ms = EXCLUDED.wind_speed_ms
                """)
                params = {}
                for idx, r in enumerate(rows):
                    params.update({
                        f"loc{idx}": int(r["location_id"]),
                        f"ts{idx}": pd.to_datetime(r["timestamp_utc"]).to_pydatetime(),
                        f"t{idx}": float(r["temperature_c"]) if pd.notna(r["temperature_c"]) else None,
                        f"h{idx}": float(r["humidity_pct"]) if pd.notna(r["humidity_pct"]) else None,
                        f"w{idx}": float(r["wind_speed_ms"]) if pd.notna(r["wind_speed_ms"]) else None,
                    })
                res = conn.execute(stmt, params)
                # Rowcount includes updates; approximate inserts
                inserted += res.rowcount or 0
            else:
                # MySQL: INSERT ... ON DUPLICATE KEY UPDATE
                stmt = text("""
                    INSERT INTO weather_hourly (location_id, timestamp_utc, temperature_c, humidity_pct, wind_speed_ms)
                    VALUES """ + ",".join([f"(:loc{idx}, :ts{idx}, :t{idx}, :h{idx}, :w{idx})" for idx in range(len(rows))]) + """
                    ON DUPLICATE KEY UPDATE
                        temperature_c = VALUES(temperature_c),
                        humidity_pct = VALUES(humidity_pct),
                        wind_speed_ms = VALUES(wind_speed_ms)
                """)
                params = {}
                for idx, r in enumerate(rows):
                    params.update({
                        f"loc{idx}": int(r["location_id"]),
                        f"ts{idx}": pd.to_datetime(r["timestamp_utc"]).to_pydatetime(),
                        f"t{idx}": float(r["temperature_c"]) if pd.notna(r["temperature_c"]) else None,
                        f"h{idx}": float(r["humidity_pct"]) if pd.notna(r["humidity_pct"]) else None,
                        f"w{idx}": float(r["wind_speed_ms"]) if pd.notna(r["wind_speed_ms"]) else None,
                    })
                res = conn.execute(stmt, params)
                inserted += res.rowcount or 0
    return inserted

# ---------- Main pipeline
def run_pipeline(cfg: Config) -> None:
    logging.info("Starting ETL for city=%s country=%s hours=%s tz=%s", cfg.city, cfg.country_code, cfg.hours, cfg.timezone)
    # Extract
    geo = geocode_city(cfg.city, cfg.country_code)
    lat, lon = float(geo["latitude"]), float(geo["longitude"])
    elevation = float(geo.get("elevation") or 0.0)
    payload = fetch_hourly_weather(lat, lon, cfg.hours, cfg.timezone)

    # Transform
    df = transform_hourly(payload, cfg.hours)
    logging.info("Transformed %d hourly rows", len(df))

    # Load
    engine = make_engine(cfg.db_url)
    init_schema(engine)
    loc_id = get_or_create_location(engine, cfg.city, cfg.country_code, lat, lon, elevation)
    inserted = upsert_weather(engine, loc_id, df)

    logging.info("Upsert complete. Rows affected (approx): %s", inserted)

def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(description="ETL: Open-Meteo hourly → SQL DB")
    p.add_argument("--city", type=str, default=None, help="City name (default from .env or Cairo)")
    p.add_argument("--country_code", type=str, default=None, help="ISO country code (e.g., EG)")
    p.add_argument("--hours", type=int, default=None, help="Limit to last N hours (default 48)")
    p.add_argument("--timezone", type=str, default=None, help="IANA timezone (e.g., Africa/Cairo)")
    return p.parse_args()

if __name__ == "__main__":
    args = parse_args()
    cfg = get_env_config(args)
    run_pipeline(cfg)
