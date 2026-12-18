-- =====================================================================
-- GOLD LAYER  (Load: business-ready / ML-ready tables)
-- Climate & Energy Transition ETL  |  Spark Declarative Pipelines (SQL)
--
-- Materialized views built from silver_country_year. Each answers one
-- analytical question; the last one is a feature table for ML training.
-- =====================================================================

-- 1) Latest profile of every country: who emits most, how clean is the
--    energy mix, which transition stage is the country in.
CREATE OR REFRESH MATERIALIZED VIEW gold_country_profile_latest
COMMENT "Most recent year with complete CO2 and energy data for each country, ranked by total CO2."
TBLPROPERTIES ("quality" = "gold")
AS
WITH ranked AS (
  SELECT *,
         ROW_NUMBER() OVER (PARTITION BY iso_code ORDER BY year DESC) AS rn
  FROM silver_country_year
  WHERE co2_per_capita IS NOT NULL
    AND renewables_share_energy IS NOT NULL
)
SELECT
  iso_code,
  country,
  year                                   AS latest_year,
  population,
  ROUND(co2, 2)                          AS co2_mt,
  ROUND(co2_per_capita, 2)               AS co2_per_capita_t,
  ROUND(energy_per_capita, 0)            AS energy_per_capita_kwh,
  ROUND(renewables_share_energy, 2)      AS renewables_share_pct,
  ROUND(low_carbon_share_energy, 2)      AS low_carbon_share_pct,
  ROUND(fossil_share_energy, 2)          AS fossil_share_pct,
  ROUND(co2_per_kwh_energy, 3)           AS co2_kg_per_kwh,
  energy_transition_stage,
  RANK() OVER (ORDER BY co2 DESC)        AS emitter_rank
FROM ranked
WHERE rn = 1;

-- 2) Global (sum of countries) trend by decade: emissions, energy use
--    and the energy-weighted share of renewables / low-carbon sources.
CREATE OR REFRESH MATERIALIZED VIEW gold_decade_trends
COMMENT "Decade-level global trends built from country rows (aggregates excluded to avoid double counting)."
TBLPROPERTIES ("quality" = "gold")
AS
SELECT
  decade,
  COUNT(DISTINCT iso_code)                                              AS countries_reporting,
  ROUND(SUM(co2) / COUNT(DISTINCT year), 1)                             AS avg_annual_co2_mt,
  ROUND(SUM(primary_energy_consumption) / COUNT(DISTINCT year), 0)      AS avg_annual_energy_twh,
  ROUND(SUM(renewables_share_energy * primary_energy_consumption)
        / SUM(CASE WHEN renewables_share_energy IS NOT NULL
                   THEN primary_energy_consumption END), 2)             AS renewables_share_pct,
  ROUND(SUM(low_carbon_share_energy * primary_energy_consumption)
        / SUM(CASE WHEN low_carbon_share_energy IS NOT NULL
                   THEN primary_energy_consumption END), 2)             AS low_carbon_share_pct,
  ROUND(SUM(co2) / SUM(primary_energy_consumption), 3)                  AS co2_kg_per_kwh
FROM silver_country_year
GROUP BY decade;

-- 3) Decoupling analysis 2010 -> 2022: did the economy grow while CO2
--    fell? (2022 is the latest year with GDP in the source data.)
CREATE OR REFRESH MATERIALIZED VIEW gold_decoupling_2010_2022
COMMENT "Classifies each country by how GDP and CO2 moved between 2010 and 2022."
TBLPROPERTIES ("quality" = "gold")
AS
WITH pivoted AS (
  SELECT
    iso_code,
    country,
    MAX(CASE WHEN year = 2010 THEN co2 END) AS co2_2010,
    MAX(CASE WHEN year = 2022 THEN co2 END) AS co2_2022,
    MAX(CASE WHEN year = 2010 THEN gdp END) AS gdp_2010,
    MAX(CASE WHEN year = 2022 THEN gdp END) AS gdp_2022,
    MAX(CASE WHEN year = 2010 THEN renewables_share_energy END) AS renew_2010,
    MAX(CASE WHEN year = 2022 THEN renewables_share_energy END) AS renew_2022
  FROM silver_country_year
  WHERE year IN (2010, 2022)
  GROUP BY iso_code, country
),
changes AS (
  SELECT *,
         ROUND(100 * (co2_2022 - co2_2010) / co2_2010, 1) AS co2_change_pct,
         ROUND(100 * (gdp_2022 - gdp_2010) / gdp_2010, 1) AS gdp_change_pct,
         ROUND(renew_2022 - renew_2010, 2)                AS renewables_share_change_pp
  FROM pivoted
  WHERE co2_2010 > 0 AND gdp_2010 > 0
    AND co2_2022 IS NOT NULL AND gdp_2022 IS NOT NULL
)
SELECT *,
  CASE
    WHEN gdp_change_pct > 0 AND co2_change_pct < 0              THEN 'Absolute decoupling'
    WHEN gdp_change_pct > 0 AND co2_change_pct < gdp_change_pct THEN 'Relative decoupling'
    WHEN gdp_change_pct > 0                                     THEN 'Coupled growth'
    ELSE 'Economic decline'
  END AS decoupling_status
FROM changes;

-- 4) ML feature table: one row per country-year from 1990 with lag,
--    rolling and target columns, ready for a CO2-per-capita forecast model.
CREATE OR REFRESH MATERIALIZED VIEW gold_ml_features (
  CONSTRAINT has_target EXPECT (target_next_year_co2_per_capita IS NOT NULL)
)
COMMENT "Feature table for forecasting next-year CO2 per capita (latest year per country has no target yet)."
TBLPROPERTIES ("quality" = "gold")
AS
SELECT
  iso_code,
  country,
  year,
  co2_per_capita,
  energy_per_capita,
  gdp_per_capita,
  renewables_share_energy,
  fossil_share_energy,
  co2_per_kwh_energy,
  co2_per_capita - LAG(co2_per_capita) OVER w                    AS co2_pc_change_1y,
  renewables_share_energy - LAG(renewables_share_energy, 5) OVER w AS renewables_change_5y,
  AVG(co2_per_capita) OVER (PARTITION BY iso_code ORDER BY year
                            ROWS BETWEEN 4 PRECEDING AND CURRENT ROW) AS co2_pc_avg_5y,
  LEAD(co2_per_capita) OVER w                                    AS target_next_year_co2_per_capita
FROM silver_country_year
WHERE year >= 1990
WINDOW w AS (PARTITION BY iso_code ORDER BY year);
