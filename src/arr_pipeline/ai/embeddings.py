"""
Generate and persist article embeddings.

Encode article titles and summaries, calculate semantic similarity
and identify the top three related articles for each record.
"""

import logging
from datetime import datetime, timezone
from functools import lru_cache

import numpy as np
from sentence_transformers import SentenceTransformer

from arr_pipeline.common.database import transaction

logger = logging.getLogger(__name__)

MODEL_NAME = "sentence-transformers/all-MiniLM-L6-v2"
EMBEDDING_DIMENSION = 384


# ---------------------------------------------------------------------------
# BLOCK 01: Initialize the embedding model
# ---------------------------------------------------------------------------
@lru_cache(maxsize=1)
def load_embedding_model() -> SentenceTransformer:
    """Load and reuse the embedding model within the current process."""

    logger.info("Loading embedding model: %s", MODEL_NAME)

    return SentenceTransformer(
        MODEL_NAME,
        device="cpu"
    )


# ---------------------------------------------------------------------------
# BLOCK 02: Generate and persist article embeddings
# ---------------------------------------------------------------------------
def generate_embeddings(con) -> None:
    """Generate embeddings and identify related articles."""

    # -----------------------------------------------------------------------
    # STEP 01: Retrieve articles from the Gold warehouse
    # -----------------------------------------------------------------------

    articles = con.execute("""
        SELECT
            article_id,
            COALESCE(title, ''),
            COALESCE(summary, '')
        FROM gold.dim_article
        ORDER BY article_id
    """).fetchall()

    if not articles:
        raise ValueError("No articles available for embedding generation")

    article_ids = [row[0] for row in articles]

    # Combine article title and summary into a single document.
    texts = [
        f"{row[1]}. {row[2]}"
        for row in articles
    ]

    logger.info("Generating embeddings for %s articles", len(articles))

    # -----------------------------------------------------------------------
    # STEP 02: Generate normalized embeddings in batches
    # -----------------------------------------------------------------------

    model = load_embedding_model()

    embeddings = model.encode(
        texts,
        batch_size=32,
        convert_to_numpy=True,
        normalize_embeddings=True,
        show_progress_bar=True
    )

    # Validate the generated vector dimensions.
    expected_shape = (len(articles), EMBEDDING_DIMENSION)

    if embeddings.shape != expected_shape:
        raise ValueError(
            f"Unexpected embedding shape: {embeddings.shape}"
        )

    if not np.isfinite(embeddings).all():
        raise ValueError("Invalid values found in generated embeddings")

    logger.info("Embedding matrix shape: %s", embeddings.shape)

    # -----------------------------------------------------------------------
    # STEP 03: Calculate pairwise cosine similarity
    # -----------------------------------------------------------------------

    # Embeddings are normalized, so their dot product equals cosine similarity.
    similarity_matrix = embeddings @ embeddings.T

    # Exclude each article from its own similarity results.
    np.fill_diagonal(similarity_matrix, -np.inf)

    # -----------------------------------------------------------------------
    # STEP 04: Identify the top three similar articles
    # -----------------------------------------------------------------------

    top_k = min(3, len(articles) - 1)

    top_indices = np.argsort(
        -similarity_matrix,
        axis=1,
        kind="stable"
    )[:, :top_k]

    generated_at = datetime.now(timezone.utc).replace(tzinfo=None)

    records = []

    for index, article_id in enumerate(article_ids):

        similar_article_ids = [
            article_ids[position]
            for position in top_indices[index]
        ]

        records.append((
            article_id,
            embeddings[index].tolist(),
            similar_article_ids,
            MODEL_NAME,
            generated_at
        ))

    # -----------------------------------------------------------------------
    # STEP 05: Persist embeddings into DuckDB
    # -----------------------------------------------------------------------

    # Transactional full refresh prevents duplicate or stale vectors.
    with transaction(con):

        con.execute("DELETE FROM ai.article_embeddings")

        con.executemany(
            """
            INSERT INTO ai.article_embeddings (
                article_id,
                embedding,
                top_similar_articles,
                model_name,
                generated_at
            )
            VALUES (?, ?, ?, ?, ?)
            """,
            records
        )

        # Reconcile generated and persisted embedding counts.
        persisted_count = con.execute("""
            SELECT COUNT(*)
            FROM ai.article_embeddings
        """).fetchone()[0]

        if persisted_count != len(articles):
            raise ValueError("Embedding reconciliation failed")

    logger.info(
        "Embedding generation completed: %s articles",
        persisted_count
    )