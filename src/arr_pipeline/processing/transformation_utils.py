"""
Business transformations for source standardization,
revenue normalization and company enrichment.
"""

import re
from decimal import Decimal, ROUND_HALF_UP

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


# ---------------------------------------------------------------------------
# Revenue parsing and currency conversion
# ---------------------------------------------------------------------------
def parse_revenue(value):
    """Parse a reported revenue value and convert it into USD."""

    if value is None:
        return None

    value = value.strip().upper().replace(",", "")

    # STEP 01: Handle missing and undisclosed revenue.
    if value in ("", "NULL", "N/A", "NA", "NOT DISCLOSED", "NONE"):
        return None

    # STEP 02: Define currency conversion rates and amount multipliers.
    currencies = {
        "$": "USD",
        "€": "EUR",
        "£": "GBP",
        "¥": "JPY"
    }

    multipliers = {
        "": 1,
        "K": 1000,
        "M": 1000000,
        "MILLION": 1000000,
        "B": 1000000000,
        "BILLION": 1000000000
    }

    # Replace currency symbols with currency codes.
    for symbol, currency in currencies.items():
        value = value.replace(symbol, currency + " ")

    # STEP 03: Split revenue ranges into individual amounts.
    parts = re.split(r"\s*[-–—]\s*", value)

    if len(parts) > 2:
        return None

    amounts = []
    currency_codes = set()

    # STEP 04: Extract currency, numeric amount and multiplier.
    pattern = (
        r"(USD|EUR|GBP|JPY)?\s*"
        r"(\d+(?:\.\d+)?)\s*"
        r"(MILLION|BILLION|K|M|B)?\s*"
        r"(USD|EUR|GBP|JPY)?"
    )

    for part in parts:

        match = re.fullmatch(pattern, part.strip())

        if not match:
            return None

        prefix, number, unit, suffix = match.groups()

        if prefix:
            currency_codes.add(prefix)

        if suffix:
            currency_codes.add(suffix)

        amount = Decimal(number) * multipliers[unit or ""]
        amounts.append(amount)

    # Reject conflicting currencies within the same observation.
    if len(currency_codes) > 1:
        return None

    currency = next(iter(currency_codes), "USD")

    # STEP 05: Calculate the midpoint for revenue ranges.
    amount = sum(amounts) / len(amounts)

    # STEP 06: Convert the reported amount into USD.
    if currency == "EUR":
        amount *= Decimal("1.1")

    elif currency == "GBP":
        amount *= Decimal("1.27")

    elif currency == "JPY":
        amount /= Decimal("150")

    # Return ARR as an integer.
    return int(amount.to_integral_value(rounding=ROUND_HALF_UP))


def normalize_revenue(df: DataFrame) -> DataFrame:
    """Normalize the revenue column and flag invalid values."""

    parse_revenue_udf = F.udf(parse_revenue, "long")

    df = df.withColumn(
        "arr_usd",
        parse_revenue_udf(F.col("revenue"))
    )

    df = df.withColumn(
        "arr_status",
        F.when(
            F.col("arr_usd") > 0, "VALID"
        ).otherwise("INVALID_OR_MISSING")
    )

    return df


#---------------------------------------------------------------------------
# BLOCK 01: Source-specific transformations
# ---------------------------------------------------------------------------
def transform_source(df: DataFrame, source: dict) -> DataFrame:
    """Clean and standardize data based on the registered source."""

    source_name = source["source_name"]

    # Common taxonomy for article categories and company industries.
    category_groups = {
        "AI_ML": [
            "ai/ml", "ai & ml", "artificial intelligence",
            "machine learning"
        ],
        "SOFTWARE": [
            "software", "saas", "enterprise software"
        ],
        "DATA_ANALYTICS": [
            "analytics", "data analytics", "big data"
        ],
        "FINTECH": [
            "financial technology", "fintech", "finance"
        ],
        "CYBERSECURITY": [
            "infosec", "security", "cybersecurity"
        ],
        "CLOUD_COMPUTING": [
            "cloud", "cloud computing", "cloud services"
        ]
    }

    # -----------------------------------------------------------------------
    # STEP 01: Company metadata standardization
    # -----------------------------------------------------------------------
    if source_name == "company_metadata":

        df = (
            df
            .withColumn("company_name", F.trim("company_name"))
            .withColumn("founded_year", F.expr("try_cast(founded_year as int)"))
            .withColumn("employee_count", F.expr("try_cast(employee_count as int)"))
            .withColumn("is_public", F.expr("try_cast(is_public as boolean)"))
            .withColumn("headquarters", F.trim("headquarters"))
            .withColumn("stock_ticker", F.upper(F.trim("stock_ticker")))
            .withColumn("industry_raw", F.col("industry"))
        )

        category_column = "industry_raw"
        target_column = "industry"

    # -----------------------------------------------------------------------
    # STEP 02: Article data standardization
    # -----------------------------------------------------------------------
    elif source_name == "tech_news":

        df = (
            df
            .withColumn("article_id", F.trim("article_id"))
            .withColumn("company_name", F.trim("company_name"))
            .withColumn("title", F.trim("title"))
            .withColumn("word_count", F.expr("try_cast(word_count as int)"))
        )

        category_column = "category"
        target_column = "category_std"

    else:
        raise ValueError(f"Unsupported source: {source_name}")

    # -----------------------------------------------------------------------
    # STEP 03: Standardize category or industry using the common taxonomy
    # -----------------------------------------------------------------------
    category = F.lower(F.trim(F.col(category_column)))
    standardized = F.lit("UNKNOWN")

    for target, source_values in category_groups.items():
        standardized = F.when(
            category.isin(*source_values), target
        ).otherwise(standardized)

    df = df.withColumn(target_column, standardized)

    # Company metadata validation is completed here.
    if source_name == "company_metadata":
        df = df.withColumn(
            "company_metadata_status",
            F.when(
                F.col("company_name").isNull() |
                (F.col("company_name") == "") |
                F.col("founded_year").isNull() |
                (F.col("founded_year") <= 0) |
                F.col("employee_count").isNull() |
                (F.col("employee_count") < 0),
                "INVALID"
            ).otherwise("VALID")
        )

        return df

    # -----------------------------------------------------------------------
    # STEP 04: Normalize article publication dates
    # -----------------------------------------------------------------------
    date_formats = [
        "yyyy-MM-dd'T'HH:mm:ssX",
        "yyyy-MM-dd",
        "MM/dd/yyyy",
        "dd/MM/yyyy",
        "dd-MM-yyyy",
        "MM-dd-yyyy",
        "dd MMM yyyy",
        "MMMM dd, yyyy"
    ]

    parsed_dates = []

    for date_format in date_formats:
        parsed_dates.append(
            F.try_to_timestamp(
                F.trim(F.col("published_date")),
                F.lit(date_format)
            )
        )

    df = (
        df
        .withColumn(
            "published_date_std",
            F.to_date(F.coalesce(*parsed_dates))
        )
        .withColumn("published_year", F.year("published_date_std"))
        .withColumn("published_quarter", F.quarter("published_date_std"))
        .withColumn("published_month", F.month("published_date_std"))
        .withColumn(
            "date_status",
            F.when(
                F.col("published_date_std").isNotNull(), "VALID"
            ).otherwise("INVALID_OR_MISSING")
        )
    )

    # -----------------------------------------------------------------------
    # STEP 05: Normalize revenue and convert into USD
    # -----------------------------------------------------------------------
    # Remove formatting characters, parse revenue amounts,
    # handle currency conversion and calculate range midpoints.

    df = normalize_revenue(df)

    return df


# ---------------------------------------------------------------------------
# BLOCK 02: Business key deduplication
# ---------------------------------------------------------------------------
def keep_latest(
        df: DataFrame,
        business_key: list[str],
        order_columns: list[str]
) -> DataFrame:
    """Retain the latest record for each business key."""

    window = Window.partitionBy(*business_key).orderBy(
        *[F.col(col).desc_nulls_last() for col in order_columns]
    )

    return (
        df.withColumn("_row_num", F.row_number().over(window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


# ---------------------------------------------------------------------------
# BLOCK 03: Company resolution and article enrichment
# ---------------------------------------------------------------------------
def enrich_articles(
        articles_df: DataFrame,
        companies_df: DataFrame
) -> DataFrame:
    """Resolve company names and enrich articles with company metadata."""

    # STEP 01: Define known company name variations.
    company_aliases = {
        "open ai": "openai",
        "openai inc.": "openai",
        "aws": "amazon web services",
        "amazon web services (aws)": "amazon web services",
        "deepmind": "google deepmind",
        "facebook ai research": "meta ai",
        "meta ai research": "meta ai",
        "microsoft azure": "microsoft",
        "azure": "microsoft",
        "nvidia corporation": "nvidia",
        "databricks inc.": "databricks",
        "snowflake inc.": "snowflake",
        "stripe inc.": "stripe",
        "mongo db": "mongodb",
        "data robot": "datarobot",
        "palantir technologies": "palantir"
    }

    # Convert the Python dictionary into a Spark lookup map.
    mapping = []

    for alias, company in company_aliases.items():
        mapping.extend([F.lit(alias), F.lit(company)])

    alias_map = F.create_map(*mapping)

    # STEP 02: Normalize article company names for matching.
    # Preserve the original company_name for source traceability.
    articles_df = articles_df.withColumn(
        "_company_key",
        F.lower(F.trim(F.col("company_name")))
    )

    # Replace known aliases with their canonical company names.
    articles_df = articles_df.withColumn(
        "_company_lookup_key",
        F.coalesce(
            F.element_at(alias_map, F.col("_company_key")),
            F.col("_company_key")
        )
    )

    # STEP 03: Prepare company reference data for the join.
    # Rename metadata lineage columns to distinguish them from article lineage.
    companies_df = companies_df.select(
        F.lower(F.trim(F.col("company_name"))).alias("_company_lookup_key"),
        F.col("company_name").alias("resolved_company_name"),
        "industry",
        "founded_year",
        "headquarters",
        "employee_count",
        "is_public",
        "stock_ticker",
        F.col("_batch_id").alias("_company_batch_id"),
        F.col("_source_file").alias("_company_source_file"),
        F.col("_source_row_number").alias("_company_source_row_number")
    )

    # STEP 04: Enrich articles using the company reference dataset.
    # Broadcast the small company dataset to avoid an unnecessary shuffle.
    # Left join ensures unmatched articles are not lost.
    enriched_df = articles_df.join(
        F.broadcast(companies_df),
        on="_company_lookup_key",
        how="left"
    )

    # STEP 05: Identify matched, alias-matched and unmatched companies.
    enriched_df = enriched_df.withColumn(
        "company_match_status",
        F.when(
            F.col("resolved_company_name").isNull(), "UNMATCHED"
        )
        .when(
            F.col("_company_key") != F.col("_company_lookup_key"),
            "ALIAS_MATCH"
        )
        .otherwise("MATCHED")
    )

    # STEP 06: Calculate company age at the time of publication.
    company_age = (
            F.year("published_date_std") - F.col("founded_year")
    )

    enriched_df = enriched_df.withColumn(
        "company_age",
        F.when(
            (F.col("founded_year") > 0) & (company_age >= 0),
            company_age
        )
    )

    # STEP 07: Classify companies based on employee count.
    enriched_df = enriched_df.withColumn(
        "company_size_category",
        F.when(
            F.col("employee_count").isNull() |
            (F.col("employee_count") < 0), "Unknown"
        )
        .when(F.col("employee_count") < 10000, "Small")
        .when(F.col("employee_count") <= 30000, "Medium")
        .otherwise("Large")
    )

    # STEP 08: Identify records eligible for ARR observation modeling.
    # Retain invalid records in Silver for investigation.
    enriched_df = enriched_df.withColumn(
        "is_valid_arr_observation",
        F.when(
            F.col("article_id").isNotNull() &
            (F.trim(F.col("article_id")) != "") &
            F.col("published_date_std").isNotNull() &
            F.col("resolved_company_name").isNotNull() &
            (F.col("arr_usd") > 0),
            True
        ).otherwise(False)
    )

    # Remove temporary columns used during company matching.
    enriched_df = enriched_df.drop(
        "_company_key",
        "_company_lookup_key"
    )

    return enriched_df
