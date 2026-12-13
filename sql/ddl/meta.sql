-- Control tables for the ingestion framework.
-- Safe to run on every start: nothing is created twice.

CREATE SCHEMA IF NOT EXISTS meta;

-- One row per pipeline execution.
CREATE TABLE IF NOT EXISTS meta.pipeline_runs (
    run_id        VARCHAR PRIMARY KEY,
    command       VARCHAR,                -- e.g. 'run', 'ingest'
    status        VARCHAR NOT NULL,       -- RUNNING | SUCCEEDED | FAILED
    started_at    TIMESTAMP NOT NULL,
    finished_at   TIMESTAMP,
    error_message VARCHAR
);

-- One row per file received.
-- A file is identified by its source + file name (POC assumption:
-- vendors do not reuse a file name for different content).
CREATE TABLE IF NOT EXISTS meta.batch_manifest (
    batch_id       VARCHAR PRIMARY KEY,
    source_id VARCHAR NOT NULL,
    source_name    VARCHAR NOT NULL,
    vendor         VARCHAR,
    file_name      VARCHAR NOT NULL,
    landing_path   VARCHAR,               -- where the archived copy lives
    status         VARCHAR NOT NULL,      -- RECEIVED | COMMITTED | FAILED | QUARANTINED
    rows_received  BIGINT,
    rows_loaded    BIGINT,
    rows_rejected  BIGINT,
    run_id         VARCHAR NOT NULL,      -- run that last processed this file
    registered_at  TIMESTAMP NOT NULL,
    committed_at   TIMESTAMP,
    error_message  VARCHAR,
    UNIQUE (source_id, file_name)
);

-- Counts per stage and batch, used for reconciliation and the run summary.
CREATE TABLE IF NOT EXISTS meta.stage_metrics (
    run_id      VARCHAR NOT NULL,
    batch_id    VARCHAR NOT NULL,
    stage       VARCHAR NOT NULL,         -- e.g. 'ingest'
    metric      VARCHAR NOT NULL,         -- e.g. 'rows_received'
    value       BIGINT NOT NULL,
    recorded_at TIMESTAMP NOT NULL
);