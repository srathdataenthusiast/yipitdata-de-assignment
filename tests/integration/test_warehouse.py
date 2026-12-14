"""Warehouse grain, relationships, lineage, and repeatability."""


def test_gold_grain(pipeline_result, warehouse):
    assert pipeline_result["second"][0] == (3, 7, 3, 7, 6, 7)
    for table, key in [("dim_company", "company_id"), ("dim_article", "article_id"), ("fact_arr_observation", "observation_id")]:
        count, unique_count = warehouse.execute(f"SELECT COUNT(*), COUNT(DISTINCT {key}) FROM gold.{table}").fetchone()
        assert count == unique_count


def test_fact_quality_and_lineage(warehouse):
    invalid = warehouse.execute("""SELECT COUNT(*) FROM gold.fact_arr_observation f
        LEFT JOIN gold.dim_article a ON f.article_id = a.article_id
        LEFT JOIN gold.dim_company c ON f.company_id = c.company_id
        WHERE a.article_id IS NULL OR (f.company_id IS NOT NULL AND c.company_id IS NULL)
           OR f.arr_usd <= 0 OR f.observation_date IS NULL OR f.batch_id IS NULL
           OR f.source_file IS NULL OR f.source_row_number IS NULL""").fetchone()[0]
    assert invalid == 0
    assert warehouse.execute("SELECT COUNT(*) FROM gold.fact_arr_observation WHERE article_id='T004'").fetchone()[0] == 0
    # Missing reference metadata must not discard valid ARR.
    assert warehouse.execute("SELECT company_id, arr_usd FROM gold.fact_arr_observation WHERE article_id='T002'").fetchone() == (None, 66_000_000)
    assert warehouse.execute("SELECT COUNT(*) FROM gold.dim_article WHERE article_id='T004'").fetchone()[0] == 1


def test_rerun_idempotency(pipeline_result):
    assert pipeline_result["first"] == pipeline_result["second"]
