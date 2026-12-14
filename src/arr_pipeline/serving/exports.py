"""
Export warehouse tables and enriched AI article datasets.

Use DuckDB native CSV exports to avoid unnecessary
DataFrame conversions and additional processing engines.
"""

import logging

from arr_pipeline.settings import Settings

logger = logging.getLogger(__name__)


# ---------------------------------------------------------------------------
# BLOCK 01: Warehouse table exports
# ---------------------------------------------------------------------------
def export_warehouse_tables(con, settings: Settings) -> None:
    """Export each modeled Gold table as a separate CSV file."""

    settings.tables_export_dir.mkdir(parents=True, exist_ok=True)

    # Define warehouse tables and their ordering keys.
    tables = {
        "dim_company": "company_id",
        "dim_article": "article_id",
        "fact_arr_observation": "observation_id"
    }

    for table_name, order_column in tables.items():

        output_path = (
            settings.tables_export_dir / f"{table_name}.csv"
        )

        # Export records directly from DuckDB.
        rows_exported = con.execute(
            f"""
            COPY (
                SELECT *
                FROM gold.{table_name}
                ORDER BY {order_column}
            )
            TO ?
            (FORMAT CSV, HEADER TRUE)
            """,
            [str(output_path)]
        ).fetchone()[0]

        logger.info(
            "Warehouse export completed: %s | Rows: %s",
            output_path.name,
            rows_exported
        )


# ---------------------------------------------------------------------------
# BLOCK 02: AI article dataset selection
# ---------------------------------------------------------------------------

# Centralize the business filtering criteria for downstream AI exports.
AI_ARTICLES_QUERY = """
    SELECT
        a.article_id,
        a.title,
        COALESCE(c.company_name, a.company_name_raw) AS company_name,
        a.published_date,
        a.category,
        f.arr_usd,
        a.summary,
        a.url,
        c.industry,
        c.founded_year,
        c.headquarters,
        c.employee_count,
        c.is_public,
        c.stock_ticker,
        a.company_age,
        a.company_size_category

    FROM gold.dim_article a

    INNER JOIN gold.fact_arr_observation f
        ON a.article_id = f.article_id

    LEFT JOIN gold.dim_company c
        ON a.company_id = c.company_id

    WHERE (a.category = 'AI_ML' OR c.industry = 'AI_ML')
      AND a.published_year BETWEEN 2022 AND 2024
      AND f.arr_usd > 50000000
"""


# ---------------------------------------------------------------------------
# BLOCK 03: Enriched AI article export
# ---------------------------------------------------------------------------
def export_ai_articles(con, settings: Settings) -> None:
    """Export qualifying AI articles with their semantic embeddings."""

    settings.outputs_dir.mkdir(parents=True, exist_ok=True)

    output_path = settings.outputs_dir / "ai_articles_enriched.csv"

    # Join qualifying articles with generated embeddings.
    # Serialize vectors and similar article IDs as JSON for CSV compatibility.
    rows_exported = con.execute(
        f"""
        COPY (
            SELECT
                a.*,
                TO_JSON(e.embedding) AS embedding,
                TO_JSON(e.top_similar_articles) AS top_similar_articles

            FROM ({AI_ARTICLES_QUERY}) a

            LEFT JOIN ai.article_embeddings e
                ON a.article_id = e.article_id

            ORDER BY a.article_id
        )
        TO ?
        (FORMAT CSV, HEADER TRUE)
        """,
        [str(output_path)]
    ).fetchone()[0]

    logger.info(
        "AI article export completed: %s | Rows: %s",
        output_path.name,
        rows_exported
    )