-- Cutover: the monthly report now comes from the lake and Postgres becomes read only. Runs only on Postgres (psql),
-- Databricks rejects this command. It applies to new connections. To undo: ALTER DATABASE inmet_br_tuned RESET default_transaction_read_only;
ALTER DATABASE inmet_br_tuned SET default_transaction_read_only = on;
