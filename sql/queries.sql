-- Counts by day
SELECT DATE(timestamp_utc) AS day, COUNT(*) AS rows
FROM weather_hourly
GROUP BY 1 ORDER BY 1 DESC;

-- Latest 20 rows joined to locations
SELECT l.city, l.country_code, h.*
FROM weather_hourly h
JOIN locations l ON l.id = h.location_id
ORDER BY h.timestamp_utc DESC
LIMIT 20;

-- Distinct locations
SELECT * FROM locations;
