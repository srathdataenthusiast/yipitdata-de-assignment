"""Source batch recovery, ingestion reconciliation and replay."""


def test_interrupted_batch_recovery(pipeline_result, warehouse):
    interrupted = dict(pipeline_result["interrupted_batches"])
    assert "company_metadata" in interrupted
    batches = warehouse.execute("SELECT source_name, batch_id FROM meta.batch_manifest").fetchall()
    assert dict(batches)["company_metadata"] == interrupted["company_metadata"]
    assert warehouse.execute("SELECT COUNT(*) FROM meta.pipeline_runs WHERE status = 'FAILED'").fetchone()[0] == 1
    assert warehouse.execute("SELECT COUNT(*) FROM meta.pipeline_runs WHERE status = 'SUCCEEDED'").fetchone()[0] == 2


def test_ingestion_reconciliation(pipeline_result, warehouse):
    rows = warehouse.execute("""SELECT source_name, status, rows_received, rows_loaded, rows_rejected
        FROM meta.batch_manifest ORDER BY source_name""").fetchall()
    assert rows == [("company_metadata", "COMMITTED", 3, 3, 0), ("tech_news", "COMMITTED", 7, 7, 0)]
    assert pipeline_result["first"][1] == pipeline_result["second"][1]
