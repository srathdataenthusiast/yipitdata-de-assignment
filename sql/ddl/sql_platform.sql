CREATE SCHEMA IF NOT EXISTS sql_ops;

CREATE SCHEMA IF NOT EXISTS analytics;


-- BLOCK 01: Workload submission tracking

CREATE TABLE IF NOT EXISTS sql_ops.workload_manifest (

    submission_date   DATE NOT NULL,
    submission_id     VARCHAR NOT NULL,

    sql_file_path     VARCHAR,
    config_file_path  VARCHAR,

    status            VARCHAR NOT NULL,

    discovered_at     TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,
    updated_at        TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    error_message     VARCHAR,

    PRIMARY KEY (submission_date, submission_id)
);


-- BLOCK 02: Registered SQL workloads

CREATE TABLE IF NOT EXISTS sql_ops.job_registry (

    job_id              VARCHAR PRIMARY KEY,
    submission_id       VARCHAR NOT NULL,
    submission_date     DATE NOT NULL,

    owner               VARCHAR NOT NULL,
    enabled             BOOLEAN DEFAULT TRUE,

    sql_file_path       VARCHAR NOT NULL,
    config_file_path    VARCHAR NOT NULL,

    cron_expression     VARCHAR NOT NULL,
    timezone            VARCHAR NOT NULL,

    destination_table   VARCHAR NOT NULL,
    write_mode          VARCHAR NOT NULL,

    max_retries         INTEGER DEFAULT 2,
    retry_delay_seconds INTEGER DEFAULT 60,

    registered_at       TIMESTAMPTZ DEFAULT CURRENT_TIMESTAMP,

    UNIQUE (submission_date, submission_id)
);