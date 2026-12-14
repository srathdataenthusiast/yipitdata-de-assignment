"""Native DuckDB vector queries and search API filtering."""
import pytest

from arr_pipeline.ai import search


def test_embeddings_and_related_ids(warehouse):
    rows = warehouse.execute("SELECT article_id, array_length(embedding), top_similar_articles FROM "
                             "ai.article_embeddings").fetchall()
    assert len(rows) == 7
    ids = {row[0] for row in rows}
    for article_id, dimension, related in rows:
        assert dimension == 384
        assert len(related) == len(set(related)) == 3
        assert article_id not in related
        assert set(related) <= ids
    score = warehouse.execute("SELECT array_cosine_similarity(embedding, embedding) FROM ai.article_embeddings LIMIT 1").fetchone()[0]
    assert score == pytest.approx(1.0, abs=1e-5)


def test_semantic_and_hybrid_search(warehouse, monkeypatch, fake_embedding_model):
    monkeypatch.setattr(search, "load_embedding_model", lambda: fake_embedding_model)
    result = search.find_similar_articles(warehouse, "language models", top_k=5).fetchall()
    assert len(result) == 5
    assert [r[-1] for r in result] == sorted((r[-1] for r in result), reverse=True)
    hybrid = search.hybrid_search(warehouse, "AI infrastructure", start_year=2022, end_year=2024,
                                  min_arr=50_000_000, ai_only=True, top_k=5).fetchall()
    assert {r[0] for r in hybrid} == {"T001", "T002", "T007"}
    assert [r[-1] for r in hybrid] == sorted((r[-1] for r in hybrid), reverse=True)


@pytest.mark.parametrize("kwargs", [{"query_text": " "}, {"query_text": "AI", "top_k": 0},
                                    {"query_text": "AI", "start_year": 2024, "end_year": 2022}])
def test_invalid_search_parameters(warehouse, kwargs):
    with pytest.raises(ValueError):
        search.hybrid_search(warehouse, **kwargs)
