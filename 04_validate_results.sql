-- Databricks notebook source
-- MAGIC %md
-- MAGIC # 04 - Validate pipeline output and produce report results
-- MAGIC Run after the pipeline update finishes. Each cell's output is one screenshot for the report.

-- COMMAND ----------

USE CATALOG workspace;
USE SCHEMA climate_etl;

-- COMMAND ----------

-- 1. Row counts per layer (report Table 4.3)
SELECT 'bronze_co2' AS table_name, COUNT(*) AS row_count FROM bronze_co2
UNION ALL SELECT 'bronze_energy', COUNT(*) FROM bronze_energy
UNION ALL SELECT 'silver_co2', COUNT(*) FROM silver_co2
UNION ALL SELECT 'silver_energy', COUNT(*) FROM silver_energy
UNION ALL SELECT 'silver_country_year', COUNT(*) FROM silver_country_year
UNION ALL SELECT 'gold_country_profile_latest', COUNT(*) FROM gold_country_profile_latest
UNION ALL SELECT 'gold_decade_trends', COUNT(*) FROM gold_decade_trends
UNION ALL SELECT 'gold_decoupling_2010_2022', COUNT(*) FROM gold_decoupling_2010_2022
UNION ALL SELECT 'gold_ml_features', COUNT(*) FROM gold_ml_features;

-- COMMAND ----------

-- 2. Top 10 emitters (latest year)
SELECT emitter_rank, country, latest_year, co2_mt, co2_per_capita_t,
       renewables_share_pct, co2_kg_per_kwh, energy_transition_stage
FROM gold_country_profile_latest
ORDER BY emitter_rank
LIMIT 10;

-- COMMAND ----------

-- 3. Decade trends (use the visualisation button: line chart of co2 and renewables share)
SELECT * FROM gold_decade_trends ORDER BY decade;

-- COMMAND ----------

-- 4. Decoupling summary
SELECT decoupling_status, COUNT(*) AS countries
FROM gold_decoupling_2010_2022
GROUP BY decoupling_status
ORDER BY countries DESC;

-- COMMAND ----------

-- 5. Large economies that grew while cutting CO2
SELECT country, gdp_change_pct, co2_change_pct, renewables_share_change_pp
FROM gold_decoupling_2010_2022
WHERE decoupling_status = 'Absolute decoupling' AND gdp_2010 > 5e11
ORDER BY co2_change_pct;

-- COMMAND ----------

-- 6. Data-quality results from the pipeline event log (expectations passed / dropped)
SELECT
  origin.flow_name AS dataset,
  exp.name         AS expectation,
  SUM(exp.passed_records) AS passed,
  SUM(exp.failed_records) AS failed
FROM event_log(TABLE(silver_country_year))
LATERAL VIEW explode(
  from_json(details:flow_progress:data_quality:expectations,
            'array<struct<name:string,dataset:string,passed_records:bigint,failed_records:bigint>>')
) AS exp
WHERE event_type = 'flow_progress'
GROUP BY ALL
ORDER BY dataset, expectation;
