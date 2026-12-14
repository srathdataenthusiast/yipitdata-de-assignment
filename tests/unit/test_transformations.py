"""Spark date, category, metadata and business-key transformations."""
from datetime import date

from arr_pipeline.processing.transformation_utils import transform_source, keep_latest


def test_article_standardization(spark):
    df = spark.createDataFrame([
        (" A1 ", " OpenAI ", " Title ", "42", "AI/ML", "2023-02-17", "$100M"),
        ("A2", "OpenAI", "Title", "42", "Artificial Intelligence", "02/03/2023", "EUR 10M"),
        ("A3", "OpenAI", "Title", "42", "Machine Learning", "14-10-2022", "0"),
        ("A4", "OpenAI", "Title", "42", "AI & ML", "2021-09-11T00:00:00Z", "N/A"),
        ("A5", "OpenAI", "Title", "42", "unmapped category", "bad date", None),
        ("A6", "OpenAI", "Title", "42", "Software", "04-05-2021", "$1M"),
        ("A7", "OpenAI", "Title", "42", "Software", "21 Feb 2020", "$1M"),
        ("A8", "OpenAI", "Title", "42", "Software", "October 19, 2022", "$1M"),
    ], "article_id string, company_name string, title string, word_count string, category string, published_date "
       "string, revenue string")
    rows = {r.article_id: r for r in transform_source(df, {"source_name": "tech_news"}).collect()}
    assert rows["A1"].company_name == "OpenAI"
    assert rows["A1"].title == "Title"
    assert rows["A1"].word_count == 42
    assert rows["A1"].published_date_std == date(2023, 2, 17)
    assert (rows["A1"].published_year, rows["A1"].published_quarter, rows["A1"].published_month) == (2023, 1, 2)
    assert rows["A2"].published_date_std == date(2023, 2, 3)  # slash: US first
    assert rows["A3"].published_date_std == date(2022, 10, 14)
    assert rows["A4"].published_date_std == date(2021, 9, 11)
    assert rows["A6"].published_date_std == date(2021, 5, 4)  # dash: EU first
    assert rows["A7"].published_date_std == date(2020, 2, 21)
    assert rows["A8"].published_date_std == date(2022, 10, 19)
    assert all(rows[key].category_std == "AI_ML" for key in ("A1", "A2", "A3", "A4"))
    assert rows["A5"].category_std == "UNKNOWN"
    assert rows["A5"].published_date_std is None
    assert rows["A5"].date_status == "INVALID_OR_MISSING"
    assert rows["A2"].arr_usd == 11_000_000
    assert rows["A3"].arr_status == "INVALID_OR_MISSING"
    assert rows["A4"].arr_usd is None


def test_company_standardization(spark):
    df = spark.createDataFrame([
        (" Example ", "2000", "10000", "true", " Test City ", " abc ", "SaaS"),
        ("Invalid", "bad", "-1", "false", "City", None, "AI/ML"),
    ], "company_name string, founded_year string, employee_count string, is_public string, headquarters string, stock_ticker string, industry string")
    rows = {r.company_name: r for r in transform_source(df, {"source_name": "company_metadata"}).collect()}
    valid = rows["Example"]
    assert valid.founded_year == 2000 and valid.employee_count == 10000
    assert valid.is_public is True and valid.stock_ticker == "ABC"
    assert valid.industry == "SOFTWARE" and valid.industry_raw == "SaaS"
    assert valid.company_metadata_status == "VALID"
    assert rows["Invalid"].company_metadata_status == "INVALID"


def test_keep_latest(spark):
    df = spark.createDataFrame([
        ("A", 1, 1, "old"), ("A", 2, 1, "new"),
        ("A", 2, 2, "latest"), ("B", 1, 1, "other"),
    ], "article_id string, batch_order int, source_row int, value string")
    rows = {r.article_id: r.value for r in keep_latest(df, ["article_id"], ["batch_order", "source_row"]).collect()}
    assert rows == {"A": "latest", "B": "other"}
