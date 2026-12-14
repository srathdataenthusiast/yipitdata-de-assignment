"""
Silver to Gold processing.

Build dimensional warehouse tables and ARR observations
from standardized and enriched Silver datasets.
"""

import logging

from arr_pipeline.common.database import transaction

logger = logging.getLogger(__name__)


def run_silver_to_gold(con, run_id: str) -> None:
    """Materialize and validate Gold warehouse tables."""

    with transaction(con):

        # -------------------------------------------------------------------
        # BLOCK 01: Refresh company dimension
        # -------------------------------------------------------------------

        # Clear existing records in dependency order.
        # Full refresh ensures idempotency and removes stale records.
        con.execute("DELETE FROM gold.fact_arr_observation")
        con.execute("DELETE FROM gold.dim_article")
        con.execute("DELETE FROM gold.dim_company")

        con.execute("""
            INSERT INTO gold.dim_company BY NAME
            SELECT
                LOWER(TRIM(company_name)) AS company_id,
                company_name,
                industry,
                industry_raw,
                founded_year,
                headquarters,
                employee_count,
                is_public,
                stock_ticker,
                company_metadata_status,

                _source_id AS source_id,
                _source_file AS source_file,
                _batch_id AS batch_id,
                _source_row_number AS source_row_number,
                _ingested_at AS ingested_at

            FROM silver.companies
        """)

        # -------------------------------------------------------------------
        # BLOCK 02: Refresh article dimension
        # -------------------------------------------------------------------

        # Preserve every article, including unmatched companies
        # and records containing invalid or missing ARR.
        con.execute("""
            INSERT INTO gold.dim_article BY NAME
            SELECT
                article_id,
                LOWER(TRIM(resolved_company_name)) AS company_id,
                company_name AS company_name_raw,
                title,
                summary,
                url,
                author,
                word_count,

                published_date_std AS published_date,
                published_date AS published_date_raw,
                published_year,
                published_quarter,
                published_month,

                category_std AS category,
                category AS category_raw,
                company_age,
                company_size_category,

                revenue AS revenue_raw,
                arr_status,
                date_status,
                company_match_status,

                _source_id AS source_id,
                _source_file AS source_file,
                _batch_id AS batch_id,
                _source_row_number AS source_row_number,
                _company_batch_id AS company_batch_id,
                _ingested_at AS ingested_at

            FROM silver.articles
        """)

        # -------------------------------------------------------------------
        # BLOCK 03: Populate ARR observation fact
        # -------------------------------------------------------------------

        # Model only valid ARR values with valid observation dates.
        # Missing company metadata does not invalidate reported ARR.
        con.execute("""
            INSERT INTO gold.fact_arr_observation BY NAME
            SELECT
                article_id AS observation_id,
                article_id,
                LOWER(TRIM(resolved_company_name)) AS company_id,

                published_date_std AS observation_date,
                published_year AS observation_year,
                published_quarter AS observation_quarter,
                published_month AS observation_month,

                arr_usd,

                _batch_id AS batch_id,
                _source_file AS source_file,
                _source_row_number AS source_row_number

            FROM silver.articles

            WHERE arr_status = 'VALID'
              AND date_status = 'VALID'
              AND arr_usd > 0
        """)

        # -------------------------------------------------------------------
        # BLOCK 04: Reconcile source and target record counts
        # -------------------------------------------------------------------

        counts = con.execute("""
            SELECT
                (SELECT COUNT(*) FROM silver.companies),
                (SELECT COUNT(*) FROM gold.dim_company),

                (SELECT COUNT(*) FROM silver.articles),
                (SELECT COUNT(*) FROM gold.dim_article),

                (
                    SELECT COUNT(*)
                    FROM silver.articles
                    WHERE arr_status = 'VALID'
                      AND date_status = 'VALID'
                      AND arr_usd > 0
                ),

                (SELECT COUNT(*) FROM gold.fact_arr_observation)
        """).fetchone()

        (
            silver_companies,
            gold_companies,
            silver_articles,
            gold_articles,
            expected_observations,
            gold_observations
        ) = counts

        if silver_companies != gold_companies:
            raise ValueError("Company dimension reconciliation failed")

        if silver_articles != gold_articles:
            raise ValueError("Article dimension reconciliation failed")

        if expected_observations != gold_observations:
            raise ValueError("ARR observation reconciliation failed")

        # -------------------------------------------------------------------
        # BLOCK 05: Validate referential integrity
        # -------------------------------------------------------------------

        # Every ARR observation must reference an existing article.
        # Non-null company IDs must reference an existing company.
        orphan_records = con.execute("""
            SELECT COUNT(*)
            FROM gold.fact_arr_observation f

            LEFT JOIN gold.dim_article a
                ON f.article_id = a.article_id

            LEFT JOIN gold.dim_company c
                ON f.company_id = c.company_id

            WHERE a.article_id IS NULL
               OR (
                   f.company_id IS NOT NULL
                   AND c.company_id IS NULL
               )
        """).fetchone()[0]

        if orphan_records > 0:
            raise ValueError(
                f"Referential integrity failed: {orphan_records} records"
            )

    logger.info("Gold company dimension: %s records", gold_companies)
    logger.info("Gold article dimension: %s records", gold_articles)
    logger.info("Gold ARR observations: %s records", gold_observations)

    logger.info("Silver to Gold completed: %s", run_id)