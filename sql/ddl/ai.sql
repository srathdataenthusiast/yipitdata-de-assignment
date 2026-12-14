CREATE SCHEMA IF NOT EXISTS ai;

CREATE TABLE IF NOT EXISTS ai.article_embeddings (
    article_id           VARCHAR PRIMARY KEY,
    embedding            FLOAT[384] NOT NULL,
    top_similar_articles VARCHAR[] NOT NULL,
    model_name           VARCHAR NOT NULL,
    generated_at         TIMESTAMP NOT NULL
);