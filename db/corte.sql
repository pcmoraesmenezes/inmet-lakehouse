-- Corte: o relatório mensal passa a sair do lake e o Postgres fica só para leitura. Roda só no Postgres (psql), o
-- Databricks não aceita este comando. Vale para conexões novas, e uma sessão ainda pode sobrepor. Para desfazer: ALTER DATABASE inmet_br_ajustado RESET default_transaction_read_only;
ALTER DATABASE inmet_br_ajustado SET default_transaction_read_only = on;
