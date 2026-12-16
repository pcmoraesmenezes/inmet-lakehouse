CREATE TABLE dw.delivery (
    year           smallint PRIMARY KEY,
    delivered_at   timestamptz NOT NULL DEFAULT now(),
    completed_at  timestamptz
);
