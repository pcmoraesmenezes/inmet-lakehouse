CREATE SCHEMA dw;

CREATE TABLE dw.estacao (
    cod            text PRIMARY KEY,
    nome           text NOT NULL,
    uf             char(2) NOT NULL,
    regiao         text,
    latitude       double precision,
    longitude      double precision,
    altitude       real,
    founded_on  date
);

CREATE TABLE dw.medicao (
    cod                 text NOT NULL REFERENCES dw.estacao (cod),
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
    PRIMARY KEY (cod, observed_at_utc)
);

CREATE TABLE dw.carga (
    id       bigserial PRIMARY KEY,
    ano      smallint NOT NULL,
    arquivo  text NOT NULL,
    linhas   integer,
    inicio   timestamptz NOT NULL DEFAULT now(),
    fim      timestamptz,
    status   text NOT NULL DEFAULT 'rodando' CHECK (status IN ('rodando', 'ok', 'erro')),
    erro     text
);
