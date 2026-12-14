"""Shared Spark and isolated end-to-end pipeline fixtures."""
import argparse
import csv
import json

import duckdb
import numpy as np
import pytest


@pytest.fixture(scope="module")
def spark():
    """Reuse Spark within a unit-test module; release it before other runs."""
    from arr_pipeline.common.utils import create_spark_session

    session = create_spark_session()
    session.conf.set("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    try:
        yield session
    finally:
        session.stop()


class FakeEmbeddingModel:
    """Deterministic 384-D test double; no model download or network access."""

    def encode(self, texts, **kwargs):
        single = isinstance(texts, str)
        texts = [texts] if single else texts
        vectors = []
        for text in texts:
            vector = np.zeros(384, dtype=np.float32)
            for char in text.lower():
                vector[ord(char) % 384] += 1
            if not np.any(vector):
                vector[0] = 1
            vectors.append(vector / np.linalg.norm(vector))
        result = np.asarray(vectors, dtype=np.float32)
        return result[0] if single else result


@pytest.fixture(scope="session")
def fake_embedding_model():
    return FakeEmbeddingModel()


def _seed_sources(settings):
    """Create synthetic source files matching the registered source contracts."""
    from arr_pipeline.common.source_config import load_sources, get_enabled_sources

    sources = get_enabled_sources(load_sources(settings.sources_config_path))
    paths = {s["source_name"]: settings.root / s["source"]["path"] for s in sources}
    for path in paths.values():
        path.mkdir(parents=True, exist_ok=True)

    def company(industry, employees):
        return dict(founded_year=2000, headquarters="Test City", employee_count=employees,
                    industry=industry, is_public=False, stock_ticker=None)

    companies = {
        "Amazon Web Services": company("Artificial Intelligence", 30000),
        "OpenAI": company("AI/ML", 9999),
        "Example Software": company("Software", 30001),
    }
    (paths["company_metadata"] / "company_metadata.json").write_text(
        json.dumps(companies), encoding="utf-8"
    )

    def article(article_id, company_name, date, category, revenue, title):
        return dict(article_id=article_id, title=title, company_name=company_name,
                    published_date=date, category=category, revenue=revenue,
                    summary="A synthetic test article about technology and growth.",
                    url=f"https://example.com/{article_id}", author="Test Author", word_count=42)

    articles = [
        article("T001", "AWS", "2023-01-15", "Cloud Computing", "$100M", "Cloud infrastructure expansion"),
        article("T002", "Unlisted AI", "2022-06-20", "Machine Learning", "EUR 60M", "Machine learning research"),
        article("T003", "OpenAI", "2023-04-20", "AI/ML", "$50M", "AI revenue threshold"),
        article("T004", "OpenAI", "2023-05-20", "AI/ML", "Not disclosed", "AI research update"),
        article("T005", "OpenAI", "2021-07-01", "AI/ML", "$200M", "Language model research"),
        article("T006", "Example Software", "2023-08-10", "Software", "$300M", "Enterprise software"),
        article("T007", "Open AI", "2024-12-31", "Artificial Intelligence", "$80M - $120M", "Large language models"),
    ]
    with (paths["tech_news"] / "tech_news.csv").open("w", newline="", encoding="utf-8") as handle:
        writer = csv.DictWriter(handle, fieldnames=list(articles[0]))
        writer.writeheader()
        writer.writerows(articles)


def _warehouse_state(settings):
    with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
        counts = tuple(con.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0] for table in (
            "silver.companies", "silver.articles", "gold.dim_company", "gold.dim_article",
            "gold.fact_arr_observation", "ai.article_embeddings"))
        batches = con.execute("""SELECT source_name, batch_id, status, rows_loaded
            FROM meta.batch_manifest ORDER BY source_name""").fetchall()
        facts = con.execute("SELECT * FROM gold.fact_arr_observation ORDER BY observation_id").fetchall()
    return counts, batches, facts


@pytest.fixture(scope="session")
def pipeline_result(tmp_path_factory, fake_embedding_model):
    """Run the actual pipeline, recover an interrupted batch, then replay it.

    All files and the warehouse are created under pytest's temporary directory.
    Only the embedding model and an intentional failure are mocked.
    """
    from arr_pipeline.settings import Settings
    from arr_pipeline import main as pipeline
    from arr_pipeline.ai import embeddings

    root = tmp_path_factory.mktemp("arr_pipeline")
    with pytest.MonkeyPatch.context() as patch:
        patch.setenv("ARR_PIPELINE_HOME", str(root))
        settings = Settings.from_env()
        assert settings.root.resolve() == root.resolve(), "Unsafe test runtime path"
        _seed_sources(settings)
        patch.setattr(embeddings, "load_embedding_model", lambda: fake_embedding_model)

        # Simulate interruption after a source has been registered and archived.
        with pytest.MonkeyPatch.context() as failure_patch:
            def interrupted(*args, **kwargs):
                raise RuntimeError("Simulated interruption before Bronze write")

            failure_patch.setattr(pipeline.landing_to_bronze, "load_batch", interrupted)
            failed_rc = pipeline.run_pipeline(settings, argparse.Namespace(command="run", stop_after="ingest"))

        assert failed_rc == 1, "Expected simulated pipeline failure"
        with duckdb.connect(str(settings.warehouse_path), read_only=True) as con:
            interrupted_batches = con.execute("SELECT source_name, batch_id FROM meta.batch_manifest").fetchall()

        args = argparse.Namespace(command="run", stop_after="serving")
        assert pipeline.run_pipeline(settings, args) == 0, "Recovery / full pipeline run failed"
        first = _warehouse_state(settings)
        assert pipeline.run_pipeline(settings, args) == 0, "Pipeline replay failed"
        second = _warehouse_state(settings)

    return {"settings": settings, "interrupted_batches": interrupted_batches,
            "first": first, "second": second}


@pytest.fixture
def warehouse(pipeline_result):
    """Read-only connection to the synthetic warehouse, never the real project DB."""
    with duckdb.connect(str(pipeline_result["settings"].warehouse_path), read_only=True) as con:
        yield con
