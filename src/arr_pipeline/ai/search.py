"""
Semantic and hybrid article search.

Combine natural-language query embeddings with DuckDB
vector similarity and structured business filters.
"""

from arr_pipeline.ai.embeddings import load_embedding_model


# ---------------------------------------------------------------------------
# BLOCK 01: Hybrid search
# ---------------------------------------------------------------------------
def hybrid_search(
    con,
    query_text: str,
    start_year: int | None = None,
    end_year: int | None = None,
    min_arr: int | None = None,
    ai_only: bool = False,
    top_k: int = 5
):
    """Search articles using semantic similarity and optional SQL filters."""

    # STEP 01: Validate search parameters.
    if not query_text.strip():
        raise ValueError("Search query cannot be empty")

    if top_k <= 0:
        raise ValueError("top_k must be greater than zero")

    if start_year is not None and end_year is not None:
        if start_year > end_year:
            raise ValueError("Invalid year range")

    # STEP 02: Generate the query embedding using the existing model.
    model = load_embedding_model()

    query_embedding = model.encode(
        query_text,
        normalize_embeddings=True
    ).tolist()

    # STEP 03: Construct optional structured filters.
    filters = []
    params = [query_embedding]

    if start_year is not None:
        filters.append("a.published_year >= ?")
        params.append(start_year)

    if end_year is not None:
        filters.append("a.published_year <= ?")
        params.append(end_year)

    if min_arr is not None:
        filters.append("f.arr_usd > ?")
        params.append(min_arr)

    if ai_only:
        filters.append(
            "(a.category = 'AI_ML' OR c.industry = 'AI_ML')"
        )

    where_clause = " AND ".join(filters) if filters else "TRUE"

    params.append(top_k)

    # STEP 04: Apply SQL filters and rank by cosine similarity.
    query = f"""
        SELECT
            a.article_id,
            a.title,
            COALESCE(c.company_name, a.company_name_raw) AS company_name,
            a.published_date,
            a.category,
            c.industry,
            f.arr_usd,
            array_cosine_similarity(
                e.embedding,
                CAST(? AS FLOAT[384])
            ) AS similarity_score

        FROM gold.dim_article a

        INNER JOIN ai.article_embeddings e
            ON a.article_id = e.article_id

        LEFT JOIN gold.dim_company c
            ON a.company_id = c.company_id

        LEFT JOIN gold.fact_arr_observation f
            ON a.article_id = f.article_id

        WHERE {where_clause}

        ORDER BY similarity_score DESC, a.article_id
        LIMIT ?
    """

    return con.sql(query, params=params)


# ---------------------------------------------------------------------------
# BLOCK 02: Semantic search
# ---------------------------------------------------------------------------
def find_similar_articles(
    con,
    query_text: str,
    top_k: int = 5
):
    """Search all articles using natural-language semantic similarity."""

    return hybrid_search(
        con,
        query_text=query_text,
        top_k=top_k
    )