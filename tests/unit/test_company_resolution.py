"""Alias matching, preservation of unmatched rows, and company size boundaries."""
from datetime import date

from arr_pipeline.processing.transformation_utils import enrich_articles


def test_company_resolution_and_size(spark):
    def company(name, employees):
        return name, "AI_ML", 2000, "City", employees, False, None, "B1", "companies.json", 1

    companies = spark.createDataFrame([
        company("Amazon Web Services", 9999), company("OpenAI", 10000),
        company("NVIDIA", 30000), company("Example", 30001),
    ], "company_name string, industry string, founded_year int, headquarters string, employee_count int, is_public "
       "boolean, stock_ticker string, _batch_id string, _source_file string, _source_row_number long")
    articles = spark.createDataFrame([
        ("A1", "AWS", date(2023, 1, 1), 100_000_000),
        ("A2", "OpenAI", date(2023, 1, 1), 100_000_000),
        ("A3", "NVIDIA", date(2023, 1, 1), 100_000_000),
        ("A4", "Example", date(2023, 1, 1), 100_000_000),
        ("A5", "Unknown Company", date(2023, 1, 1), 100_000_000),
    ], "article_id string, company_name string, published_date_std date, arr_usd long")
    rows = {r.article_id: r for r in enrich_articles(articles, companies).collect()}
    assert len(rows) == 5
    assert rows["A1"].resolved_company_name == "Amazon Web Services"
    assert rows["A1"].company_name == "AWS"
    assert rows["A1"].company_match_status == "ALIAS_MATCH"
    assert rows["A1"].company_age == 23
    assert rows["A2"].company_match_status == "MATCHED"
    assert [rows[k].company_size_category for k in ("A1", "A2", "A3", "A4", "A5")] == ["Small", "Medium", "Medium", "Large", "Unknown"]
    assert rows["A5"].company_match_status == "UNMATCHED"
    assert rows["A5"].resolved_company_name is None
