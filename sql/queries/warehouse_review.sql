-- YipitData ARR pipeline: read-only warehouse review
-- Run from the DuckDB CLI: .read sql/queries/warehouse_review.sql
-- Run after: arr-pipeline run

SELECT '01 - Warehouse counts and grain' AS review_section;
SELECT 'dim_company' AS table_name, COUNT(*) AS total_rows,
       COUNT(DISTINCT company_id) AS unique_keys
FROM gold.dim_company
UNION ALL
SELECT 'dim_article', COUNT(*), COUNT(DISTINCT article_id)
FROM gold.dim_article
UNION ALL
SELECT 'fact_arr_observation', COUNT(*), COUNT(DISTINCT observation_id)
FROM gold.fact_arr_observation;

SELECT '02 - Sample dimension and fact records' AS review_section;
SELECT company_id, company_name, industry, founded_year, employee_count
FROM gold.dim_company ORDER BY company_id LIMIT 5;
SELECT article_id, company_id, company_name_raw, published_date, category,
       revenue_raw, arr_status, company_match_status
FROM gold.dim_article ORDER BY article_id LIMIT 5;
SELECT observation_id, article_id, company_id, observation_date, arr_usd
FROM gold.fact_arr_observation ORDER BY observation_id LIMIT 5;

SELECT '03 - Referential integrity and ARR quality (all counts should be zero)' AS review_section;
SELECT COUNT(*) AS orphan_articles
FROM gold.fact_arr_observation f
LEFT JOIN gold.dim_article a ON f.article_id = a.article_id
WHERE a.article_id IS NULL;
SELECT COUNT(*) AS orphan_company_references
FROM gold.dim_article a
LEFT JOIN gold.dim_company c ON a.company_id = c.company_id
WHERE a.company_id IS NOT NULL AND c.company_id IS NULL;
SELECT COUNT(*) AS orphan_fact_company_references
FROM gold.fact_arr_observation f
LEFT JOIN gold.dim_company c ON f.company_id = c.company_id
WHERE f.company_id IS NOT NULL AND c.company_id IS NULL;
SELECT COUNT(*) AS invalid_fact_records
FROM gold.fact_arr_observation f
JOIN gold.dim_article a ON f.article_id = a.article_id
WHERE f.arr_usd IS NULL OR f.arr_usd <= 0
   OR a.arr_status IS DISTINCT FROM 'VALID'
   OR a.date_status IS DISTINCT FROM 'VALID'
   OR f.company_id IS DISTINCT FROM a.company_id;

SELECT '04 - Data quality and unmatched company observations' AS review_section;
SELECT arr_status, COUNT(*) AS records
FROM gold.dim_article GROUP BY arr_status ORDER BY arr_status;
SELECT company_match_status, COUNT(*) AS records
FROM gold.dim_article GROUP BY company_match_status ORDER BY company_match_status;
SELECT a.company_name_raw, COUNT(*) AS valid_arr_observations
FROM gold.fact_arr_observation f
JOIN gold.dim_article a ON f.article_id = a.article_id
WHERE f.company_id IS NULL
GROUP BY a.company_name_raw ORDER BY valid_arr_observations DESC, a.company_name_raw;

SELECT '05 - ARR history and source article lineage (OpenAI example)' AS review_section;
SELECT c.company_name, f.observation_date, f.arr_usd, a.article_id,
       a.title, a.url, a.revenue_raw, f.source_file, f.batch_id,
       f.source_row_number
FROM gold.fact_arr_observation f
JOIN gold.dim_company c ON f.company_id = c.company_id
JOIN gold.dim_article a ON f.article_id = a.article_id
WHERE LOWER(c.company_name) = 'openai'
ORDER BY f.observation_date DESC, a.article_id DESC LIMIT 10;

SELECT '06 - Latest reported ARR per resolved company' AS review_section;
-- ARR is a point-in-time measure: select the latest report, do not sum it.
-- Same-day ties use article_id as a deterministic tie-breaker, not a time ordering.
SELECT c.company_name, f.observation_date, f.arr_usd, f.article_id
FROM gold.fact_arr_observation f
JOIN gold.dim_company c ON f.company_id = c.company_id
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY f.company_id
    ORDER BY f.observation_date DESC, f.article_id DESC
) = 1
ORDER BY c.company_name;

SELECT '07 - Latest observed ARR within each quarter (OpenAI example)' AS review_section;
SELECT c.company_name, f.observation_year, f.observation_quarter,
       f.observation_date, f.arr_usd, f.article_id
FROM gold.fact_arr_observation f
JOIN gold.dim_company c ON f.company_id = c.company_id
WHERE LOWER(c.company_name) = 'openai'
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY f.company_id, f.observation_year, f.observation_quarter
    ORDER BY f.observation_date DESC, f.article_id DESC
) = 1
ORDER BY f.observation_year, f.observation_quarter;

SELECT '08 - Required AI article population' AS review_section;
SELECT COUNT(*) AS qualifying_articles
FROM gold.dim_article a
JOIN gold.fact_arr_observation f ON a.article_id = f.article_id
LEFT JOIN gold.dim_company c ON a.company_id = c.company_id
WHERE (a.category = 'AI_ML' OR c.industry = 'AI_ML')
  AND a.published_year BETWEEN 2022 AND 2024
  AND f.arr_usd > 50000000;

SELECT '09 - Embedding coverage and related article integrity' AS review_section;
SELECT COUNT(*) AS total_embeddings,
       COUNT(DISTINCT article_id) AS unique_articles,
       MIN(array_length(embedding)) AS min_dimensions,
       MAX(array_length(embedding)) AS max_dimensions,
       COUNT(*) FILTER (WHERE array_length(top_similar_articles) <> 3
                         OR list_contains(top_similar_articles, article_id)) AS invalid_related_lists
FROM ai.article_embeddings;

SELECT '10 - SQL vector similarity (ART0029 example)' AS review_section;
SELECT a.article_id, d.title,
       array_cosine_similarity(a.embedding, b.embedding) AS similarity_score
FROM ai.article_embeddings a
CROSS JOIN ai.article_embeddings b
JOIN gold.dim_article d ON d.article_id = a.article_id
WHERE b.article_id = 'ART0029' AND a.article_id <> b.article_id
ORDER BY similarity_score DESC, a.article_id LIMIT 3;

SELECT '11 - Latest pipeline runs' AS review_section;
SELECT run_id, command, status, started_at, finished_at
FROM meta.pipeline_runs ORDER BY started_at DESC LIMIT 5;
