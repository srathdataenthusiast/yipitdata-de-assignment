-- ===========================================================================
-- Gold warehouse schema
-- ===========================================================================
CREATE SCHEMA IF NOT EXISTS gold;


-- ===========================================================================
-- TABLE 01: Company dimension
-- Grain: One record per canonical company
-- ===========================================================================
CREATE TABLE IF NOT EXISTS gold.dim_company (

    company_id              VARCHAR PRIMARY KEY,
    company_name            VARCHAR NOT NULL,
    industry                VARCHAR,
    industry_raw            VARCHAR,
    founded_year            INTEGER,
    headquarters            VARCHAR,
    employee_count          INTEGER,
    is_public               BOOLEAN,
    stock_ticker            VARCHAR,
    company_metadata_status VARCHAR,

    -- Source lineage
    source_id               VARCHAR,
    source_file             VARCHAR,
    batch_id                VARCHAR,
    source_row_number       BIGINT,
    ingested_at             TIMESTAMP
);


-- ===========================================================================
-- TABLE 02: Article dimension
-- Grain: One record per source article
-- ===========================================================================
CREATE TABLE IF NOT EXISTS gold.dim_article (

    article_id              VARCHAR PRIMARY KEY,
    company_id              VARCHAR,
    company_name_raw        VARCHAR,
    title                   VARCHAR,
    summary                 VARCHAR,
    url                     VARCHAR,
    author                  VARCHAR,
    word_count              INTEGER,

    -- Standardized publication attributes
    published_date          DATE,
    published_date_raw      VARCHAR,
    published_year          INTEGER,
    published_quarter       INTEGER,
    published_month         INTEGER,

    -- Classification
    category                VARCHAR,
    category_raw            VARCHAR,
    company_age             INTEGER,
    company_size_category   VARCHAR,

    -- Data quality and revenue traceability
    revenue_raw             VARCHAR,
    arr_status              VARCHAR,
    date_status             VARCHAR,
    company_match_status    VARCHAR,

    -- Source lineage
    source_id               VARCHAR,
    source_file             VARCHAR,
    batch_id                VARCHAR,
    source_row_number       BIGINT,
    company_batch_id        VARCHAR,
    ingested_at             TIMESTAMP
);


-- ===========================================================================
-- TABLE 03: ARR observation fact
-- Grain: One valid reported ARR observation per article
-- ===========================================================================
CREATE TABLE IF NOT EXISTS gold.fact_arr_observation (

    observation_id          VARCHAR PRIMARY KEY,
    article_id              VARCHAR NOT NULL UNIQUE,
    company_id              VARCHAR,
    observation_date        DATE NOT NULL,
    observation_year        INTEGER,
    observation_quarter     INTEGER,
    observation_month       INTEGER,

    -- Normalized business measure
    arr_usd                 BIGINT NOT NULL CHECK (arr_usd > 0),

    -- Source lineage
    batch_id                VARCHAR,
    source_file             VARCHAR,
    source_row_number       BIGINT
);