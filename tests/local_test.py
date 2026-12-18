"""Local test of the pipeline logic with plain PySpark (no Databricks).

It runs the REAL silver code from 02_silver.py and the REAL gold SQL from
03_gold.sql on the two CSV files:
  * bronze is emulated: CSV read with every column as string + metadata cols
  * `pyspark.pipelines` is replaced by a tiny stub that records expectations,
    and the test applies the drop rules exactly like the pipeline would.

Usage:  python tests/local_test.py <folder with owid-co2-data.csv and owid-energy-data.csv>
"""
import json
import re
import sys
import types
from pathlib import Path

from pyspark.sql import SparkSession, functions as F

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(sys.argv[1])

spark = (SparkSession.builder.master("local[*]").appName("climate_etl_test")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.ansi.enabled", "true")      # same default as Databricks serverless
         .getOrCreate())
spark.sparkContext.setLogLevel("ERROR")

# --- stub for `from pyspark import pipelines as dp` -------------------------
registry = {}


def _entry(fn):
    return registry.setdefault(fn.__name__, {"drop": {}, "warn": {}, "fn": fn})


def materialized_view(name=None, **_):
    def deco(fn):
        e = _entry(fn)
        e["name"] = name or fn.__name__
        return fn
    return deco


def expect_all_or_drop(rules):
    def deco(fn):
        _entry(fn)["drop"].update(rules)
        return fn
    return deco


def expect_all(rules):
    def deco(fn):
        _entry(fn)["warn"].update(rules)
        return fn
    return deco


dp = types.ModuleType("pyspark.pipelines")
dp.materialized_view = materialized_view
dp.table = materialized_view
dp.expect_all_or_drop = expect_all_or_drop
dp.expect_all = expect_all
sys.modules["pyspark.pipelines"] = dp
import pyspark  # noqa: E402
pyspark.pipelines = dp

# --- bronze emulation --------------------------------------------------------
for name, file in [("bronze_co2", "owid-co2-data.csv"), ("bronze_energy", "owid-energy-data.csv")]:
    (spark.read.option("header", True).option("inferSchema", False).csv(str(DATA / file))
     .withColumn("_source_file", F.lit(file))
     .withColumn("_ingested_at", F.current_timestamp())
     .createOrReplaceTempView(name))

# --- silver: run the real module ----------------------------------------------
src = (ROOT / "pipeline/transformations/02_silver.py").read_text()
ns = {"spark": spark, "__name__": "silver"}
exec(compile(src, "02_silver.py", "exec"), ns)

results = {"expectations": {}, "counts": {}}
for fn_name in ["silver_co2", "silver_energy", "silver_country_year"]:
    e = registry[fn_name]
    df = e["fn"]().cache()
    total = df.count()
    exp = {}
    for rule, cond in {**e["drop"], **e["warn"]}.items():
        failed = df.filter(f"NOT coalesce(({cond}), false)").count()
        exp[rule] = {"failed": failed, "action": "drop" if rule in e["drop"] else "warn"}
    for cond in e["drop"].values():
        df = df.filter(f"coalesce(({cond}), false)")
    df.createOrReplaceTempView(e["name"])
    results["expectations"][e["name"]] = {"input_rows": total, **exp}
    results["counts"][e["name"]] = df.count()

# --- gold: run the real SQL ----------------------------------------------------
gold_sql = (ROOT / "pipeline/transformations/03_gold.sql").read_text()
gold_sql = "\n".join(l for l in gold_sql.splitlines() if not l.strip().startswith("--"))
for stmt in [s.strip() for s in gold_sql.split(";") if s.strip()]:
    name = re.search(r"MATERIALIZED VIEW (\w+)", stmt).group(1)
    body = re.split(r"^AS\s*$", stmt, maxsplit=1, flags=re.M)[1]
    spark.sql(f"CREATE OR REPLACE TEMP VIEW {name} AS {body}")
    results["counts"][name] = spark.table(name).count()

for t in ["bronze_co2", "bronze_energy"]:
    results["counts"][t] = spark.table(t).count()

QUERIES = {
    "top_emitters": """SELECT emitter_rank, country, latest_year, co2_mt, co2_per_capita_t,
                   renewables_share_pct, co2_kg_per_kwh, energy_transition_stage
                   FROM gold_country_profile_latest ORDER BY emitter_rank LIMIT 10""",
    "decade_trends": "SELECT * FROM gold_decade_trends ORDER BY decade",
    "decoupling_summary": """SELECT decoupling_status, COUNT(*) AS countries FROM gold_decoupling_2010_2022
                   GROUP BY decoupling_status ORDER BY countries DESC""",
    "big_decouplers": """SELECT country, gdp_change_pct, co2_change_pct, renewables_share_change_pp
                   FROM gold_decoupling_2010_2022
                   WHERE decoupling_status = 'Absolute decoupling' AND gdp_2010 > 5e11
                   ORDER BY co2_change_pct""",
    "india_features": """SELECT year, ROUND(co2_per_capita,3) co2_per_capita, ROUND(renewables_share_energy,2) renewables_share_energy,
                   ROUND(co2_pc_change_1y,3) co2_pc_change_1y, ROUND(co2_pc_avg_5y,3) co2_pc_avg_5y,
                   ROUND(target_next_year_co2_per_capita,3) target_next_year FROM gold_ml_features WHERE iso_code='IND'
                   ORDER BY year DESC LIMIT 5""",
    "stage_counts": """SELECT energy_transition_stage, COUNT(*) AS countries FROM gold_country_profile_latest
                   GROUP BY energy_transition_stage ORDER BY countries DESC""",
    "year_range": "SELECT min(year) AS min_year, max(year) AS max_year, count(distinct iso_code) AS countries FROM silver_country_year",
}
results["tables"] = {}
for key, q in QUERIES.items():
    pdf = spark.sql(q).toPandas()
    results["tables"][key] = {"columns": list(pdf.columns), "rows": pdf.astype(object).where(pdf.notna(), None).values.tolist()}
    print(f"\n== {key} ==")
    print(pdf.to_string(index=False))

print(json.dumps({k: v for k, v in results.items() if k != "tables"}, indent=2))
(Path(__file__).parent / "local_results.json").write_text(json.dumps(results, indent=2, default=str))
spark.stop()
