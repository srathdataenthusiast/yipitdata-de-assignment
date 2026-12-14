"""
Bronze to Silver processing.

Read committed Bronze batches for each registered source,
standardize and deduplicate records, enrich articles with
company metadata and persist validated data into DuckDB.
"""

import logging

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from arr_pipeline.settings import Settings
from arr_pipeline.common import audit
from arr_pipeline.common.utils import read_parquet
from arr_pipeline.common.database import write_to_duckdb, transaction

from arr_pipeline.processing.transformation_utils import (
    transform_source,
    enrich_articles,
    keep_latest
)
from arr_pipeline.common.utils import read_parquet

logger = logging.getLogger(__name__)


def run_bronze_to_silver(
    con,
    spark: SparkSession,
    settings: Settings,
    sources: list[dict],
    run_id: str
) -> None:
    """Process registered Bronze sources and persist Silver datasets."""

    datasets = {}

    # -----------------------------------------------------------------------
    # BLOCK 01: Retrieve batch registration timestamps
    # -----------------------------------------------------------------------

    # Retrieve original batch timestamps to determine which record
    # should be retained when duplicate business keys exist.
    batches = con.execute(
        """
        SELECT batch_id, CAST(registered_at AS VARCHAR)
        FROM meta.batch_manifest
        WHERE status = 'COMMITTED'
        """
    ).fetchall()

    batch_df = spark.createDataFrame(
        batches,
        "_batch_id string, _batch_registered_at string"
    )

    batch_df = batch_df.withColumn(
        "_batch_registered_at",
        F.col("_batch_registered_at").cast("timestamp")
    )

    # -----------------------------------------------------------------------
    # BLOCK 02: Source-wise Bronze processing
    # -----------------------------------------------------------------------

    for source in sources:

        source_name = source["source_name"]
        business_key = source["contract"]["business_key"]

        logger.info("Processing Silver source: %s", source_name)

        # Retrieve successfully ingested Bronze batch paths.
        paths = audit.get_batch_paths(
            con,
            settings,
            source,
            layer="bronze",
            status="COMMITTED"
        )

        if not paths:
            logger.warning("No Bronze batches for %s", source_name)
            continue

        # For snapshot datasets, select the latest registered snapshot.
        if source["contract"]["feed_type"] == "snapshot":
            paths = [paths[-1]]

        # Read compatible batches belonging to the current source.
        df = read_parquet(spark, paths)

        # Attach batch registration timestamps for deduplication.
        df = df.join(
            F.broadcast(batch_df),
            on="_batch_id",
            how="inner"
        )

        # Apply source-specific business transformations.
        df = transform_source(df, source)

        # Retain the latest record for each business key.
        df = keep_latest(
            df,
            business_key=business_key,
            order_columns=[
                "_batch_registered_at",
                "_batch_id",
                "_source_row_number"
            ]
        )

        # Store each standardized dataset independently.
        datasets[source_name] = df

    # -----------------------------------------------------------------------
    # BLOCK 03: Retrieve required datasets
    # -----------------------------------------------------------------------

    if "company_metadata" not in datasets or "tech_news" not in datasets:
        raise ValueError("Required source datasets are missing")

    companies_df = datasets["company_metadata"]
    articles_df = datasets["tech_news"]

    # -----------------------------------------------------------------------
    # BLOCK 04: Company resolution and article enrichment
    # -----------------------------------------------------------------------

    articles_df = enrich_articles(articles_df, companies_df)

    # -----------------------------------------------------------------------
    # BLOCK 05: Calculate Silver processing metrics
    # -----------------------------------------------------------------------

    company_metrics = companies_df.groupBy("_batch_id").agg(
        F.count("*").alias("rows_retained")
    ).collect()

    article_metrics = articles_df.groupBy("_batch_id").agg(

        F.count("*").alias("rows_retained"),

        F.sum(
            F.when(F.col("arr_status") == "VALID", 1).otherwise(0)
        ).alias("valid_arr"),

        F.sum(
            F.when(F.col("arr_status") != "VALID", 1).otherwise(0)
        ).alias("invalid_arr"),

        F.sum(
            F.when(F.col("date_status") != "VALID", 1).otherwise(0)
        ).alias("invalid_dates"),

        F.sum(
            F.when(
                F.col("company_match_status") == "UNMATCHED", 1
            ).otherwise(0)
        ).alias("unmatched_companies")

    ).collect()

    # -----------------------------------------------------------------------
    # BLOCK 06: Persist Silver datasets and audit metrics
    # -----------------------------------------------------------------------

    # Persist both Silver tables and their audit metrics together.
    # Roll back database changes if any operation fails.
    with transaction(con):

        # Refresh the company reference snapshot.
        write_to_duckdb(
            con,
            companies_df,
            target_table="silver.companies",
            staging_path=settings.staging_dir / "companies",
            write_mode="overwrite"
        )

        # Insert or update article records using article_id.
        write_to_duckdb(
            con,
            articles_df,
            target_table="silver.articles",
            staging_path=settings.staging_dir / "articles",
            write_mode="merge",
            business_key=["article_id"]
        )

        # Record batch-level metrics using the existing audit utility.
        for row in company_metrics + article_metrics:

            metrics = row.asDict()
            batch_id = metrics.pop("_batch_id")

            audit.record_metrics(
                con,
                run_id=run_id,
                batch_id=batch_id,
                stage="silver",
                metrics=metrics
            )

    logger.info(
        "Bronze to Silver processing completed: %s",
        run_id
    )