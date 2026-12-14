"""CSV schema, filter boundaries, completeness and vector serialization."""
import csv
import json
import math


def _read_csv(path):
    with path.open(newline="", encoding="utf-8") as handle:
        reader = csv.DictReader(handle)
        return reader.fieldnames, list(reader)


def test_warehouse_csv_exports(pipeline_result):
    settings = pipeline_result["settings"]
    for table, expected, key in [("dim_company", 3, "company_id"), ("dim_article", 7, "article_id"), ("fact_arr_observation", 6, "observation_id")]:
        fields, rows = _read_csv(settings.tables_export_dir / f"{table}.csv")
        assert key in fields
        assert len(rows) == expected
        assert len({r[key] for r in rows}) == expected


def test_ai_article_csv(pipeline_result):
    fields, rows = _read_csv(pipeline_result["settings"].outputs_dir / "ai_articles_enriched.csv")
    assert fields == ["article_id", "title", "company_name", "published_date", "category", "arr_usd", "summary", "url", "industry", "founded_year", "headquarters", "employee_count", "is_public", "stock_ticker", "company_age", "company_size_category", "embedding", "top_similar_articles"]
    assert {row["article_id"] for row in rows} == {"T001", "T002", "T007"}
    assert len(rows) == 3
    for row in rows:
        assert 2022 <= int(row["published_date"][:4]) <= 2024
        assert int(row["arr_usd"]) > 50_000_000
        assert row["category"] == "AI_ML" or row["industry"] == "AI_ML"
        embedding = json.loads(row["embedding"])
        related = json.loads(row["top_similar_articles"])
        assert len(embedding) == 384 and all(math.isfinite(x) for x in embedding)
        assert len(related) == len(set(related)) == 3
        assert row["article_id"] not in related
