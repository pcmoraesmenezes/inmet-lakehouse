CREATE SCHEMA dw;

CREATE TABLE dw.estacao (
    station_code            text PRIMARY KEY,
    name           text NOT NULL,
    state             char(2) NOT NULL,
    region         text,
    latitude       double precision,
    longitude      double precision,
    altitude       real,
    founded_on  date
);

CREATE TABLE dw.medicao (
    station_code                 text NOT NULL REFERENCES dw.estacao (station_code),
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

CREATE TABLE dw.medicao_2016 PARTITION OF dw.medicao FOR VALUES FROM ('2016-01-01') TO ('2017-01-01');
CREATE TABLE dw.medicao_2017 PARTITION OF dw.medicao FOR VALUES FROM ('2017-01-01') TO ('2018-01-01');
CREATE TABLE dw.medicao_2018 PARTITION OF dw.medicao FOR VALUES FROM ('2018-01-01') TO ('2019-01-01');
CREATE TABLE dw.medicao_2019 PARTITION OF dw.medicao FOR VALUES FROM ('2019-01-01') TO ('2020-01-01');
CREATE TABLE dw.medicao_2020 PARTITION OF dw.medicao FOR VALUES FROM ('2020-01-01') TO ('2021-01-01');
CREATE TABLE dw.medicao_2021 PARTITION OF dw.medicao FOR VALUES FROM ('2021-01-01') TO ('2022-01-01');
CREATE TABLE dw.medicao_2022 PARTITION OF dw.medicao FOR VALUES FROM ('2022-01-01') TO ('2023-01-01');
CREATE TABLE dw.medicao_2023 PARTITION OF dw.medicao FOR VALUES FROM ('2023-01-01') TO ('2024-01-01');
CREATE TABLE dw.medicao_2024 PARTITION OF dw.medicao FOR VALUES FROM ('2024-01-01') TO ('2025-01-01');
CREATE TABLE dw.medicao_2025 PARTITION OF dw.medicao FOR VALUES FROM ('2025-01-01') TO ('2026-01-01');
CREATE TABLE dw.medicao_outros PARTITION OF dw.medicao DEFAULT;

-- Índice comum na data: a carga grava uma estação por vez, e o BRIN não se mostrou útil nessa ordem física.
CREATE INDEX medicao_data_idx ON dw.medicao (observed_at_utc);

CREATE TABLE dw.carga (
    id       bigserial PRIMARY KEY,
    year      smallint NOT NULL,
    arquivo  text NOT NULL,
    linhas   integer,
    inicio   timestamptz NOT NULL DEFAULT now(),
    fim      timestamptz,
    status   text NOT NULL DEFAULT 'rodando' CHECK (status IN ('rodando', 'ok', 'erro')),
    erro     text
);
