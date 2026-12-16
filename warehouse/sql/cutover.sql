-- Corte: o relatório mensal passes a sair do lake e o Postgres fica só para reading. Roda só no Postgres (psql), o
-- Databricks não aceita este comando. Vale para conexões new_stations, e uma sessão ainda pode sobrepor. Para desfazer: ALTER DATABASE inmet_br_tuned RESET default_transaction_read_only;
ALTER DATABASE inmet_br_tuned SET default_transaction_read_only = on;
