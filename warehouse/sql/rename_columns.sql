-- Atualiza os nomes de coluna de um banco já carregado, sem reescrever dado. Roda uma vez por banco (psql).
SET default_transaction_read_only = off;
ALTER TABLE dw.estacao RENAME COLUMN data_fundacao TO founded_on;
ALTER TABLE dw.medicao RENAME COLUMN data_hora_utc TO observed_at_utc;
ALTER TABLE dw.medicao RENAME COLUMN pressao_mb TO pressure_mb;
ALTER TABLE dw.medicao RENAME COLUMN pressao_max_mb TO pressure_max_mb;
ALTER TABLE dw.medicao RENAME COLUMN pressao_min_mb TO pressure_min_mb;
ALTER TABLE dw.medicao RENAME COLUMN radiacao_kjm2 TO radiation_kj_m2;
ALTER TABLE dw.medicao RENAME COLUMN temp_ar_c TO air_temp_c;
ALTER TABLE dw.medicao RENAME COLUMN temp_orvalho_c TO dew_point_c;
ALTER TABLE dw.medicao RENAME COLUMN temp_orvalho_max_c TO dew_point_max_c;
ALTER TABLE dw.medicao RENAME COLUMN temp_orvalho_min_c TO dew_point_min_c;
ALTER TABLE dw.medicao RENAME COLUMN umid_max_pct TO humidity_max_pct;
ALTER TABLE dw.medicao RENAME COLUMN umid_min_pct TO humidity_min_pct;
ALTER TABLE dw.medicao RENAME COLUMN umid_pct TO humidity_pct;
ALTER TABLE dw.medicao RENAME COLUMN vento_dir_gr TO wind_direction_deg;
ALTER TABLE dw.medicao RENAME COLUMN vento_rajada_ms TO wind_gust_ms;
ALTER TABLE dw.medicao RENAME COLUMN vento_vel_ms TO wind_speed_ms;
