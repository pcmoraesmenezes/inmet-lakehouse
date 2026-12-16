CREATE SCHEMA dw;

CREATE TABLE dw.station (
    station_code            text PRIMARY KEY,
    name           text NOT NULL,
    state             char(2) NOT NULL,
    region         text,
    latitude       double precision,
    longitude      double precision,
    altitude       real,
    founded_on  date
);

CREATE TABLE dw.measurement (
    station_code                 text NOT NULL REFERENCES dw.station (station_code),
    observed_at_utc       timestamp NOT NULL,
    precip_mm           real,
    pressure_mb          real,
    pressure_max_mb      real,
    pressure_min_mb      real,
    radiation_kj_m2       real,
    air_temp_c           real,
    dew_point_c      real,
    temp_max_c          real,
    temp_min_c          real,
    dew_point_max_c  real,
    dew_point_min_c  real,
    humidity_max_pct        real,
    humidity_min_pct        real,
    humidity_pct            real,
    wind_direction_deg        real,
    wind_gust_ms     real,
    wind_speed_ms        real,
    PRIMARY KEY (station_code, observed_at_utc)
) PARTITION BY RANGE (observed_at_utc);

CREATE TABLE dw.measurement_2016 PARTITION OF dw.measurement FOR VALUES FROM ('2016-01-01') TO ('2017-01-01');
CREATE TABLE dw.measurement_2017 PARTITION OF dw.measurement FOR VALUES FROM ('2017-01-01') TO ('2018-01-01');
CREATE TABLE dw.measurement_2018 PARTITION OF dw.measurement FOR VALUES FROM ('2018-01-01') TO ('2019-01-01');
CREATE TABLE dw.measurement_2019 PARTITION OF dw.measurement FOR VALUES FROM ('2019-01-01') TO ('2020-01-01');
CREATE TABLE dw.measurement_2020 PARTITION OF dw.measurement FOR VALUES FROM ('2020-01-01') TO ('2021-01-01');
CREATE TABLE dw.measurement_2021 PARTITION OF dw.measurement FOR VALUES FROM ('2021-01-01') TO ('2022-01-01');
CREATE TABLE dw.measurement_2022 PARTITION OF dw.measurement FOR VALUES FROM ('2022-01-01') TO ('2023-01-01');
CREATE TABLE dw.measurement_2023 PARTITION OF dw.measurement FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');
CREATE TABLE dw.measurement_2024 PARTITION OF dw.measurement FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
CREATE TABLE dw.measurement_2025 PARTITION OF dw.measurement FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
CREATE TABLE dw.measurement_other PARTITION OF dw.measurement DEFAULT;

-- Plain index on the date: the load writes one station at a time, and BRIN was not useful in that physical order.
CREATE INDEX measurement_time_idx ON dw.measurement (observed_at_utc);

CREATE TABLE dw.load (
    id       bigserial PRIMARY KEY,
    year      smallint NOT NULL,
    source_file  text NOT NULL,
    row_count   integer,
    started_at   timestamptz NOT NULL DEFAULT now(),
    finished_at      timestamptz,
    status   text NOT NULL DEFAULT 'running' CHECK (status IN ('running', 'ok', 'error')),
    error_message     text
);
