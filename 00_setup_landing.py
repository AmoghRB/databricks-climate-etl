# Databricks notebook source
# MAGIC %md
# MAGIC # 00 - Setup: schema, landing volume and raw files
# MAGIC Climate & Energy Transition ETL (Software Engineering with MLOps, CI54)
# MAGIC
# MAGIC Run this notebook **once** before the pipeline. It:
# MAGIC 1. creates the schema `workspace.climate_etl`
# MAGIC 2. creates the Unity Catalog volume `landing` (the "data lake" folder)
# MAGIC 3. downloads the two public CSV datasets into it
# MAGIC
# MAGIC If the download cell fails (no internet from serverless compute), download the two
# MAGIC files on your laptop and upload them in **Catalog > workspace > climate_etl > landing**
# MAGIC into the folders `co2/` and `energy/`.

# COMMAND ----------

CATALOG = "workspace"      # default catalog in Databricks Free Edition
SCHEMA = "climate_etl"
VOLUME = "landing"

DATASETS = {
    "co2": "https://raw.githubusercontent.com/owid/co2-data/master/owid-co2-data.csv",
    "energy": "https://raw.githubusercontent.com/owid/energy-data/master/owid-energy-data.csv",
}

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {CATALOG}.{SCHEMA}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {CATALOG}.{SCHEMA}.{VOLUME}")
print(f"Schema and volume ready: /Volumes/{CATALOG}/{SCHEMA}/{VOLUME}")

# COMMAND ----------

import os
import urllib.request
from datetime import date

base = f"/Volumes/{CATALOG}/{SCHEMA}/{VOLUME}"
for name, url in DATASETS.items():
    folder = f"{base}/{name}"
    os.makedirs(folder, exist_ok=True)
    # date-stamped file name: a re-download lands as a NEW file, which the
    # streaming bronze table picks up incrementally
    existing = [f for f in os.listdir(folder) if f.endswith(".csv")]
    if existing:
        print(f"skip  {folder} already has {existing} (uploaded or downloaded before)")
        continue
    target = f"{folder}/owid-{name}-{date.today().isoformat()}.csv"
    try:
        urllib.request.urlretrieve(url, target)
        print(f"saved {target}  ({os.path.getsize(target) / 1e6:.1f} MB)")
    except Exception as e:  # serverless may block internet: upload the CSV through the UI instead
        print(f"could not download {url}: {e}\nUpload the CSV into {folder} through Catalog Explorer.")

# COMMAND ----------

# MAGIC %md ### Check what is in the landing zone

# COMMAND ----------

for name in DATASETS:
    display(dbutils.fs.ls(f"{base}/{name}"))
