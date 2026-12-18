-- =====================================================================
-- BRONZE LAYER  (Extract)
-- Climate & Energy Transition ETL  |  Spark Declarative Pipelines (SQL)
--
-- Reads the two raw CSV files from the Unity Catalog volume exactly as
-- they arrive. Every column is kept as STRING so nothing is lost or
-- mis-parsed; types are fixed later in the silver layer.
-- Streaming tables + read_files (Auto Loader) make ingestion incremental:
-- a new file dropped into the folder is picked up on the next update,
-- files already processed are not read again.
-- =====================================================================

-- Dataset 1: Our World in Data - CO2 and Greenhouse Gas Emissions
CREATE OR REFRESH STREAMING TABLE bronze_co2
COMMENT "Raw OWID CO2 & GHG emissions data (country x year), all columns as strings, with ingestion metadata."
TBLPROPERTIES ("quality" = "bronze")
AS SELECT
  *,
  _metadata.file_path   AS _source_file,
  current_timestamp()   AS _ingested_at
FROM STREAM read_files(
  '/Volumes/workspace/climate_etl/landing/co2/',
  format            => 'csv',
  header            => true,
  inferColumnTypes  => false
);

-- Dataset 2: Our World in Data - Energy (consumption mix, electricity)
CREATE OR REFRESH STREAMING TABLE bronze_energy
COMMENT "Raw OWID energy mix data (country x year), all columns as strings, with ingestion metadata."
TBLPROPERTIES ("quality" = "bronze")
AS SELECT
  *,
  _metadata.file_path   AS _source_file,
  current_timestamp()   AS _ingested_at
FROM STREAM read_files(
  '/Volumes/workspace/climate_etl/landing/energy/',
  format            => 'csv',
  header            => true,
  inferColumnTypes  => false
);
