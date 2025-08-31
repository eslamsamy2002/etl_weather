# ETL Pipeline with Python & SQL (Weather → PostgreSQL/MySQL)

This project implements a simple, production-style ETL pipeline that:
- **Extracts** hourly weather data from the **Open-Meteo** API (no API key required).
- **Transforms** it into a clean, tabular format.
- **Loads** it into a relational database (**PostgreSQL** or **MySQL**) using SQLAlchemy.

You can schedule this script to run hourly/daily to keep your database updated.

---

## 1) Prerequisites

- Python 3.10+
- One of:
  - **PostgreSQL 14+** (recommended)
  - **MySQL 8+** (or MariaDB 10.5+)
- Create an empty database, e.g. `weatherdb`.

### Example: create DB and user (PostgreSQL)
```sql
-- In psql as a superuser (adjust password and db name as needed):
CREATE DATABASE weatherdb;
CREATE USER weather_user WITH PASSWORD 'strong_password';
GRANT ALL PRIVILEGES ON DATABASE weatherdb TO weather_user;
```

### Example: create DB and user (MySQL)
```sql
-- In mysql as root (adjust password and db name as needed):
CREATE DATABASE weatherdb;
CREATE USER 'weather_user'@'%' IDENTIFIED BY 'strong_password';
GRANT ALL PRIVILEGES ON weatherdb.* TO 'weather_user'@'%';
FLUSH PRIVILEGES;
```

---

## 2) Project Setup

```bash
# Create & activate a virtual environment (Windows)
python -m venv .venv
.\.venv\Scripts\activate

# or on Linux/Mac
python3 -m venv .venv
source .venv/bin/activate

# Install dependencies
pip install -r requirements.txt
```

Copy **.env.example** to **.env** and fill in your database URL and city:

```bash
cp .env.example .env
```

**Examples**

- PostgreSQL:
  - `DB_URL=postgresql+psycopg2://weather_user:strong_password@localhost:5432/weatherdb`
- MySQL:
  - `DB_URL=mysql+pymysql://weather_user:strong_password@localhost:3306/weatherdb`

---

## 3) Initialize Tables

You can let the Python script auto-create tables. Or run the SQL manually if you prefer strict DDLs.

- PostgreSQL DDL: `schema_postgres.sql`
- MySQL DDL: `schema_mysql.sql`

```bash
# Optional: apply schema manually
psql -d weatherdb -U weather_user -f schema_postgres.sql
# or
mysql -u weather_user -p weatherdb < schema_mysql.sql
```

---

## 4) Run the ETL

```bash
# Default city (Cairo) and timezone (Africa/Cairo)
python etl_weather.py

# Override via CLI
python etl_weather.py --city "Alexandria" --country_code "EG" --hours 48 --timezone "Africa/Cairo"
```

The script will:
1. Geocode your city (lat/lon) via Open-Meteo geocoding.
2. Fetch hourly forecast for temperature, humidity, and wind speed.
3. Clean & normalize to tidy rows.
4. Upsert into your DB (unique on `location_id, timestamp_utc`).

---

## 5) Verify Data

Open `sql/queries.sql` for useful checks, e.g.:

```sql
-- Row counts by day
SELECT DATE(timestamp_utc) AS day, COUNT(*) AS rows
FROM weather_hourly h
JOIN locations l ON l.id = h.location_id
GROUP BY 1 ORDER BY 1 DESC;

-- Latest rows for your city
SELECT l.city, h.*
FROM weather_hourly h
JOIN locations l ON l.id = h.location_id
ORDER BY h.timestamp_utc DESC
LIMIT 20;
```

---

## 6) Schedule the Job

### Linux (cron)
```cron
# Run every hour at minute 5
5 * * * * /path/to/.venv/bin/python /path/to/etl_weather.py >> /var/log/etl_weather.log 2>&1
```

### Windows (Task Scheduler)
- Action: Start a program → Program/script: `python`
- Add arguments: `C:\path\to\etl_weather.py`
- Start in: `C:\path\to`

---

## 7) Switch to Another Source (crypto, GitHub, etc.)

- Replace the **extract** section in `etl_weather.py` with calls to:
  - **CoinGecko** (crypto prices, no API key)
  - **GitHub REST API** (repos/search; better with a token to avoid rate limits)
- Keep the **transform** to produce a clean DataFrame.
- Reuse the **load** helpers (upsert pattern, SQLAlchemy engine).

---

## 8) Troubleshooting

- If you see SSL or driver errors, confirm your DB URL dialect matches your DB:
  - `postgresql+psycopg2://...`
  - `mysql+pymysql://...`
- If tables aren't created, check permissions and run the schema SQL manually.
- If timezones look off, set `--timezone` to your local tz (e.g., `Africa/Cairo`).

Happy building! 🚀
