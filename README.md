# YipitData — Data Engineering Take-Home Assignment

A local data engineering and AI pipeline for cleaning technology news articles, integrating company metadata, modeling reported ARR observations, and enabling semantic search.

**Quick start:** [Environment setup](setup.md) · [Run the pipeline](#9-pipeline-execution) · [Review the warehouse](#11-example-queries-and-usage) · [Run tests](#13-testing-and-data-quality)

## 1. Project Overview

The project processes technology news articles and company metadata into a queryable analytical warehouse. It retains the original source files, standardizes messy data, resolves company names and builds a historical record of reported Annual Recurring Revenue (ARR).

The pipeline also generates an enriched AI article dataset, article embeddings and semantic search capabilities. It runs locally using Python, PySpark and DuckDB without a separate database server or Spark cluster.

## 2. Requirements and Objectives

- Clean revenue values, convert them into USD and handle missing or invalid data.
- Standardize publication dates, article categories and company industries.
- Resolve company names and enrich articles using reference metadata.
- Build warehouse tables that support ARR analysis over time and source traceability.
- Prevent duplicate records when the pipeline is rerun.
- Export all modeled tables and the qualifying AI article dataset as CSV files.
- Generate embeddings, related article IDs and semantic and hybrid search results.

## 3. Technology Stack

| Technology | Purpose |
| --- | --- |
| Python 3.11 | Pipeline orchestration, utilities and application logic |
| PySpark 3.5.8 | Ingestion, data cleaning, deduplication and enrichment |
| Apache Parquet | Bronze storage and interchange between Spark and DuckDB |
| DuckDB 2.0.1 | Metadata, Silver and Gold tables, analytical SQL and vector storage |
| YAML | Source configuration and ingestion contracts |
| Sentence Transformers | Article and query embeddings using `all-MiniLM-L6-v2` |
| NumPy | Pairwise similarity and related article selection |
| pytest | Automated unit and integration tests |

See [requirements.txt](requirements.txt) for the Python dependencies.

## 4. Project Structure

```text
.
├── configs/
│   └── sources.yaml              # Source definitions and ingestion contracts
├── data/                         # Local input and intermediate data
│   ├── inbox/                    # Incoming source files
│   ├── landing/                  # Archived original files
│   ├── bronze/                   # Batch-partitioned Parquet data
│   └── _staging/                 # Temporary interchange files
├── sql/
│   ├── ddl/                      # Metadata, Gold and AI schema definitions
│   └── queries/
│       └── warehouse_review.sql  # Reviewer SQL queries
├── src/arr_pipeline/
│   ├── common/                   # Database, audit, source configuration and utilities
│   ├── ingestion/                # Source-to-Landing and Landing-to-Bronze
│   ├── processing/               # Bronze-to-Silver and Silver-to-Gold
│   ├── serving/                  # CSV exports
│   ├── ai/                       # Embedding generation and search
│   ├── settings.py               # Runtime paths and settings
│   └── main.py                   # Command-line entry point
├── tests/                        # Unit and integration tests
├── scripts/
│   └── open_warehouse.sh          # Read-only DuckDB launcher
├── warehouse/                    # Generated local DuckDB database
├── outputs/                      # Generated CSV deliverables
├── docs/
│   └── data_architecture.md      # Detailed architecture and modeling decisions
├── setup.md                      # Environment setup and troubleshooting
├── requirements.txt
├── pyproject.toml
└── README.md
```

Runtime directories are created by the pipeline. The input datasets must be placed in the configured inbox paths before the first run.

## 5. System Requirements

| Requirement | Recommended |
| --- | --- |
| Operating system | macOS, Linux or Windows using WSL2 |
| Python | 3.11.x |
| Java | JDK 17 |
| Memory | 8 GB RAM or more |
| Network | Dependency installation and initial embedding model download |
| Database server / Spark cluster | Not required |

The implementation was tested locally on macOS with Python 3.11.2 and Java 17. Other operating systems should be checked using the setup guide's runtime smoke test.

## 6. Installation and Environment Setup

Follow the [local environment setup guide](setup.md) for Java configuration, platform-specific instructions and troubleshooting.

From the repository root, after installing Python 3.11 and configuring Java 17:

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
python -m pip install -e .

export PYSPARK_PYTHON="$(command -v python)"
export PYSPARK_DRIVER_PYTHON="$PYSPARK_PYTHON"

java -version
python --version
arr-pipeline --help
```

On macOS, set Java explicitly if needed:

```bash
export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
export PATH="$JAVA_HOME/bin:$PATH"
```

### DuckDB command-line access

Use the CLI version that matches the Python DuckDB package (2.0.1 for this project). If the matching CLI is not already installed by `requirements.txt`, install it separately:

```bash
python -m pip install duckdb-cli==2.0.1
.venv/bin/duckdb --version
python -c "import duckdb; print(duckdb.__version__)"
```

Use `.venv/bin/duckdb` rather than a system-installed DuckDB executable to avoid database storage-version errors. The CLI is optional for pipeline execution; the Python package is required.

## 7. Input Datasets

Use the original files supplied with the assignment. The pipeline expects the following locations, defined in [configs/sources.yaml](configs/sources.yaml):

| File | Inbox path | Feed type | Source records |
| --- | --- | --- | ---: |
| `company_metadata.json` | `data/inbox/company_metadata/company_metadata.json` | Snapshot | 21 |
| `tech_news.csv` | `data/inbox/tech_news/tech_news.csv` | Incremental | 750 |

Create the inbox directories if they do not exist:

```bash
mkdir -p data/inbox/company_metadata data/inbox/tech_news
```

Copy the supplied JSON and CSV files into their respective directories. Use the original filenames for the supplied dataset. Each new delivery should have a unique filename within its source.

The source metadata is treated as provided for this exercise, rather than corrected using external company information.

## 8. Data Architecture and Modelling

```mermaid
flowchart LR
    A[Source files] --> B[Landing: original files]
    B --> C[Bronze: Parquet]
    C --> D[Silver: clean and enriched tables]
    D --> E[Gold: dimensions and ARR fact]
    E --> F[Warehouse CSV exports]
    E --> G[Article embeddings]
    G --> H[Semantic and hybrid search]
    E --> I[AI article CSV]
    G --> I
    M[DuckDB metadata and audit] -.-> C
    M -.-> D
```

Landing preserves the original files. Bronze stores structurally validated records with batch and source lineage. Silver uses PySpark for cleaning, standardization, deduplication and company enrichment. Gold uses DuckDB SQL to build the analytical model.

### Gold warehouse model

| Table | Grain | Primary key |
| --- | --- | --- |
| `gold.dim_company` | One row per canonical company | `company_id` |
| `gold.dim_article` | One row per source article | `article_id` |
| `gold.fact_arr_observation` | One valid reported ARR observation per article | `observation_id` |

The fact table links to the article and company dimensions through `article_id` and `company_id`. Company IDs use normalized canonical company names. Observation IDs use article IDs because each source article has at most one ARR observation.

The article dimension retains invalid revenue values, source lineage and quality flags for investigation. Valid ARR observations with unmatched company metadata remain in the fact table with a null company ID. The article dimension retains their source company name.

ARR is a point-in-time reported measure, not an additive transaction. Use the latest observation for a company or the latest observation within each quarter rather than summing reported ARR across articles.

The full design, recovery strategy and production considerations are described in the [Data Architecture Document](docs/data_architecture.md).

## 9. Pipeline Execution

From the repository root, ensure the virtual environment is
activated and the input files are available.

Before executing any pipeline command, close existing DuckDB
CLI sessions and notebook database connections.

### Run the complete pipeline

```bash
arr-pipeline run
```

This executes all stages and regenerates the required CSV outputs.

### Run up to a specific stage

Choose any of the following commands depending on the
stage you want to review.

**Stage 01 — Ingestion**

```bash
arr-pipeline run --stop-after ingest
```

**Stage 02 — Silver**

```bash
arr-pipeline run --stop-after silver
```

**Stage 03 — Gold**

```bash
arr-pipeline run --stop-after gold
```

**Stage 04 — Serving and AI**

```bash
arr-pipeline run --stop-after serving
```

### Ingest an individual source file

```bash
arr-pipeline ingest --source tech_news --file data/inbox/tech_news/tech_news.csv
```

### Check pipeline execution status

```bash
arr-pipeline status
```

Previously committed input deliveries are skipped. Silver replays
committed Bronze batches, while Gold and embedding tables are
refreshed.

The `--stop-after` option determines where execution ends,
not where it starts.

This runs ingestion, Silver processing, Gold modeling, embedding generation and CSV exports. The first embedding run downloads the pretrained model if it is not cached.

Individual execution options:

| Command | Purpose |
| --- | --- |
| `arr-pipeline run --stop-after ingest` | Source → Landing → Bronze |
| `arr-pipeline run --stop-after silver` | Process through Silver |
| `arr-pipeline run --stop-after gold` | Process through Gold |
| `arr-pipeline run --stop-after serving` | Run all stages, including exports and embeddings |
| `arr-pipeline status` | Display pipeline runs and batch manifest |

To ingest a specific delivery without running the downstream stages:

```bash
arr-pipeline ingest --source tech_news --file data/inbox/tech_news/tech_news.csv
```

Previously committed input deliveries are skipped. Silver replays the selected committed Bronze batches; Gold and embedding tables are refreshed. Running `arr-pipeline run` again regenerates all four CSV outputs without adding duplicate modeled records.

## 10. Generated Outputs

The required CSV files are generated in `outputs/`:

| File | Records from supplied dataset |
| --- | ---: |
| [dim_company.csv](outputs/tables/dim_company.csv) | 21 |
| [dim_article.csv](outputs/tables/dim_article.csv) | 750 |
| [fact_arr_observation.csv](outputs/tables/fact_arr_observation.csv) | 558 |
| [ai_articles_enriched.csv](outputs/ai_articles_enriched.csv) | 121 |

The AI export contains articles with:

- Article category **or** company industry classified as `AI_ML`.
- Publication year between 2022 and 2024, inclusive.
- Valid ARR greater than USD 50 million.

It contains the 17 requested fields plus `top_similar_articles` (18 columns in total). Embeddings and related article IDs are serialized as JSON in the CSV.

The queryable warehouse is generated at `warehouse/arr_warehouse.duckdb`. The database file is optional for submission and can be regenerated using the pipeline. All four CSV files are required deliverables.

## 11. Example Queries and Usage

### Open the warehouse

### Run the warehouse review queries

After completing the full pipeline, execute the following command
from the repository root:

```bash
.venv/bin/duckdb -readonly warehouse/arr_warehouse.duckdb < sql/queries/warehouse_review.sql
```

This executes all review queries and automatically closes
the database connection.

### Interactive warehouse exploration (optional)

To explore the warehouse manually, use the
[warehouse launcher](scripts/open_warehouse.sh):

```bash
bash scripts/open_warehouse.sh
```

Inside DuckDB, execute the
[warehouse review queries](sql/queries/warehouse_review.sql):

```sql
.read sql/queries/warehouse_review.sql
```

Exit using `.quit` before executing another pipeline command.

### Company ARR history with article lineage

```sql
SELECT c.company_name, f.observation_date, f.arr_usd,
       a.title, a.url
FROM gold.fact_arr_observation f
JOIN gold.dim_company c ON f.company_id = c.company_id
JOIN gold.dim_article a ON f.article_id = a.article_id
WHERE c.company_name = 'OpenAI'
ORDER BY f.observation_date DESC, f.article_id;
```

### Latest reported ARR per matched company

```sql
SELECT c.company_name, f.observation_date, f.arr_usd, f.article_id
FROM gold.fact_arr_observation f
JOIN gold.dim_company c ON f.company_id = c.company_id
QUALIFY ROW_NUMBER() OVER (
    PARTITION BY f.company_id
    ORDER BY f.observation_date DESC, f.article_id
) = 1
ORDER BY c.company_name;
```

For a quarterly view, also partition by `observation_year` and `observation_quarter`. The article ID provides a deterministic tie-breaker when several articles have the same publication date; it does not establish which report was published later that day.

### Close the warehouse

Before running the pipeline again, exit DuckDB:

```sql
.quit
```

Also close any active database connections in Jupyter notebooks.
DuckDB does not allow a separate process to write to the database
while another process holds a conflicting file lock.

## 12. Semantic Search

The [embedding module](src/arr_pipeline/ai/embeddings.py) encodes each article's title and summary using `all-MiniLM-L6-v2`. All 750 articles are represented by normalized 384-dimensional vectors in `ai.article_embeddings`. The three most similar other articles are calculated using cosine similarity, excluding the current article.

The [search module](src/arr_pipeline/ai/search.py) supports natural-language semantic search and structured filters. From Python or Jupyter, after running the full pipeline:

```python
from arr_pipeline.settings import Settings
from arr_pipeline.common.database import connect
from arr_pipeline.ai.search import find_similar_articles, hybrid_search

with connect(Settings.from_env()) as con:
    find_similar_articles(
        con,
        query_text="Companies developing large language models",
        top_k=5
    ).show()

    hybrid_search(
        con,
        query_text="AI infrastructure and cloud expansion",
        start_year=2022,
        end_year=2024,
        min_arr=50_000_000,
        ai_only=True,
        top_k=5
    ).show()
```

For article-to-article similarity, the stored vectors can be queried directly in DuckDB without loading the embedding model:

```sql
SELECT a.article_id,
       array_cosine_similarity(a.embedding, b.embedding) AS similarity_score
FROM ai.article_embeddings a
CROSS JOIN ai.article_embeddings b
WHERE b.article_id = 'ART0029'
  AND a.article_id <> b.article_id
ORDER BY similarity_score DESC, a.article_id
LIMIT 3;
```

### Generate a warehouse review report

For a quick review without opening an interactive DuckDB session,
see the [sample warehouse report](docs/sample_outputs/warehouse_review.txt).

To regenerate the report after executing the full pipeline:

```bash
./scripts/generate_review_report.sh
```

The report contains warehouse counts, dimensional integrity checks,
data quality results, ARR history, quarterly observations, embedding
validation and vector similarity examples.

The database connection is closed automatically after execution.

## 13. Testing and Data Quality

Run automated tests from the repository root:

```bash
python -m pytest tests/unit -v --tb=short
python -m pytest tests/integration -v --tb=short
```

To run all tests together:

```bash
python -m pytest tests -v --tb=short
```

### Verified results

| Validation | Result |
| --- | ---: |
| Unit tests | 26 passed |
| Integration tests | 12 passed |
| Total test cases passed | 38 |
| Ingestion records loaded | 771 |
| Ingestion rejects | 0 |
| Unique Silver articles | 750 |
| Valid publication dates | 750 |
| Valid ARR observations | 558 |
| Invalid or missing ARR records | 192 |
| Direct company matches | 674 |
| Alias matches | 48 |
| Unmatched company records | 28 |
| Company resolution rate | 96.3% |
| Embedding matrix | 750 × 384 |

Unit and integration suites were executed separately and both passed. Integration tests use synthetic input data, temporary databases and a mocked embedding model. The actual pretrained model and full pipeline were also run manually on the supplied datasets.

Tests cover revenue parsing, date and category normalization, company resolution, deduplication, interrupted batch recovery, reconciliation, Gold table grain and lineage, rerun idempotency, CSV exports and search.

Given the time available for the assignment, testing focuses on critical business logic and end-to-end correctness. Passing all 38 cases does not imply complete code coverage.

## 14. Assumptions and Design Decisions

| Area | Decision |
| --- | --- |
| ARR interpretation | Reported article revenue is treated as an ARR observation on the publication date, as required by the exercise. It is not verified company master data. |
| Currency conversion | Fixed exercise rates: EUR × 1.1, GBP × 1.27, JPY ÷ 150. Unspecified currency defaults to USD. |
| Revenue ranges | Use the midpoint and round normalized USD amounts to an integer. Missing, unsupported or non-positive values do not become valid facts. |
| Ambiguous dates | Slash-separated numeric dates use US-first parsing; dash-separated non-ISO numeric dates use EU-first parsing. The other interpretation is tried when the preferred format fails. |
| Company resolution | Case-insensitive exact matching and known aliases. Unmatched names are retained and flagged. |
| Company age and size | Age is calculated at publication; size uses supplied employee counts: Small below 10,000, Medium 10,000–30,000, Large above 30,000. |
| Delivery identity | Unique source ID and filename; original archived files are treated as immutable. |
| Snapshot data | Latest registered committed company snapshot is used. |
| Deduplication | Latest batch registration takes precedence; source row ordinal provides a tie-breaker within a batch. |
| Data modeling | Natural keys and current-snapshot dimensions. Selected raw values and lineage are retained to support auditability in exported tables. |
| Search | Exact cosine similarity across the local dataset; no external vector database. |

## 15. Known Limitations

- This is a local batch implementation with one active pipeline writer, not a distributed production deployment.
- Silver replays committed Bronze data; it does not maintain an independent incremental processing checkpoint. Gold and embedding tables are fully refreshed.
- The company dimension represents the current reference snapshot. Historical changes to company attributes are not tracked as SCD Type 2. Employee counts may not reflect the article publication date.
- Company resolution is based on known aliases, not general fuzzy matching. Ambiguous company identities remain unmatched.
- Date interpretation follows documented precedence; ambiguous dates cannot always be resolved without additional source information.
- Input schema changes require contract and transformation updates. Automatic schema migration is not implemented.
- Pairwise embedding similarity has quadratic memory and computation costs. Larger datasets would need a more scalable retrieval strategy.
- Database operations are transactional within individual stages, but the whole pipeline and CSV exports are not one atomic transaction.

For production-scale orchestration, failure recovery, backfills, schema evolution and architecture trade-offs, see the [Data Architecture Document](docs/data_architecture.md).
