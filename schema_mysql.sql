START TRANSACTION;

CREATE TABLE IF NOT EXISTS locations (
    id BIGINT AUTO_INCREMENT PRIMARY KEY,
    city VARCHAR(255) NOT NULL,
    country_code VARCHAR(8),
    latitude DOUBLE NOT NULL,
    longitude DOUBLE NOT NULL,
    elevation DOUBLE,
    created_at TIMESTAMP NOT NULL DEFAULT CURRENT_TIMESTAMP,
    UNIQUE KEY ux_city_country (city, country_code)
) ENGINE=InnoDB;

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
) ENGINE=InnoDB;

COMMIT;
