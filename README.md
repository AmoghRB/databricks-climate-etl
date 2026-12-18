# Climate & Energy Transition ETL on Databricks

Built for the Software Engineering with MLOps course (24CI54) at Ramaiah Institute of Technology, Bengaluru.

A Bronze → Silver → Gold pipeline built with **Spark Declarative Pipelines** (Lakeflow) on
**Databricks Free Edition**. It joins two public datasets from Our World in Data and produces
analytics tables and an ML feature table.

| Dataset | Source | Grain | Size |
|---|---|---|---|
| CO2 and Greenhouse Gas Emissions | https://github.com/owid/co2-data | country × year, 1750–2024 | ~56k rows, 79 columns |
| Energy (consumption mix, electricity) | https://github.com/owid/energy-data | country × year, 1900–2025 | ~23k rows, 130 columns |

## Screenshots

**Pipeline graph from the Databricks run:** 2 bronze → 3 silver → 4 gold datasets, all expectations recorded.

![Databricks pipeline graph](docs/pipeline_graph.png)

| Architecture | Result: emissions vs clean-energy share by decade |
|---|---|
| ![Architecture](docs/architecture.png) | ![Decade trends](docs/decade_trends.png) |

## Architecture

```
GitHub (OWID CSVs)
   │  00_setup_landing.py  (download)
   ▼
UC Volume /Volumes/workspace/climate_etl/landing/{co2,energy}/
   │  read_files (Auto Loader), incremental
   ▼
BRONZE  bronze_co2, bronze_energy                 streaming tables, all STRING + _source_file, _ingested_at
   │  02_silver.py  (cast, clean, dedupe, expectations)
   ▼
SILVER  silver_co2, silver_energy  ──join──►  silver_country_year (features)
   │  03_gold.sql
   ▼
GOLD    gold_country_profile_latest   latest profile + emitter rank
        gold_decade_trends            global trend per decade
        gold_decoupling_2010_2022     GDP vs CO2 decoupling class
        gold_ml_features              lag/rolling features + next-year target
```

## Files

| File | Purpose |
|---|---|
| `00_setup_landing.py` | Notebook: creates schema + volume, downloads both CSVs |
| `pipeline/transformations/01_bronze.sql` | Bronze streaming tables (SQL) |
| `pipeline/transformations/02_silver.py` | Silver cleaning, typing, join, features, expectations (PySpark) |
| `pipeline/transformations/03_gold.sql` | Gold materialized views (SQL) |
| `04_validate_results.sql` | Notebook: row counts, results and data-quality queries for the report |
| `tests/local_test.py` | Runs the same silver + gold code locally with PySpark |

## Data-quality checks (expectations)

| Table | Rule | On violation |
|---|---|---|
| silver_co2 | country present, year 1750–2100, co2 ≥ 0, population > 0 | drop row |
| silver_energy | country present, year 1900–2100, energy ≥ 0, every share between 0 and 100 | drop row |
| silver_country_year | co2 present, energy present and > 0 | drop row |
| silver_country_year | population present, GDP present | warn (kept, counted) |
| gold_ml_features | next-year target present | warn (latest year has no target) |

Aggregate rows ("World", "Asia", income groups…) are flagged `is_country = false` and kept out of the
joined table, so totals are not double counted.

## How to run (Databricks Free Edition)

1. Sign in at https://www.databricks.com/learn/free-edition.
2. **Import the code**: Workspace → your user folder → ⋮ → Import → upload this folder
   (or create the files and paste the code). Keep the `pipeline/transformations/` structure.
3. **Setup**: open `00_setup_landing.py`, attach to Serverless, *Run all*.
   - If the download fails, download the two CSVs from the links above and upload them in
     Catalog → workspace → climate_etl → landing, into folders `co2/` and `energy/`.
4. **Create the pipeline**: Jobs & Pipelines → Create → ETL pipeline.
   - Name: `climate_energy_etl`
   - Default catalog `workspace`, default schema `climate_etl`
   - Source code: add the three files in `pipeline/transformations/`
   - Serverless, Triggered mode
5. Click **Run pipeline**. The graph shows 2 bronze → 3 silver → 4 gold datasets.
   Open each node to see row counts and expectation results.
6. Open `04_validate_results.sql` and *Run all*. Each cell is one report screenshot.
7. **Workflow (job)**: Jobs & Pipelines → Create → Job `climate_energy_job` with three tasks:
   `setup` (notebook 00) → `etl` (pipeline task: climate_energy_etl) → `validate` (notebook 04).
   Add a schedule (e.g. weekly, Monday 06:00) and run it once for the screenshot.

## Local test (optional)

```bash
pip install pyspark==4.0.1 pandas pyarrow
python tests/local_test.py /path/to/folder/with/both/csvs
```

The test replaces `pyspark.pipelines` with a small stub, applies the expectation rules exactly like the
pipeline would, and prints row counts and the main results.
