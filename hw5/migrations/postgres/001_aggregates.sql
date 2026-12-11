CREATE TABLE IF NOT EXISTS daily_metrics (
    date date NOT NULL,
    metric text NOT NULL,
    dimension text NOT NULL DEFAULT '',
    value double precision,
    computed_at timestamptz NOT NULL,
    PRIMARY KEY (date, metric, dimension)
);

CREATE TABLE IF NOT EXISTS export_jobs (
    date date PRIMARY KEY,
    requested_at timestamptz NOT NULL DEFAULT now(),
    exported_at timestamptz
);
