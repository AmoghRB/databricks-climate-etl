# =====================================================================
# SILVER LAYER  (Transform)
# Climate & Energy Transition ETL  |  Spark Declarative Pipelines (PySpark)
#
# - selects the columns we need and casts them to proper types
# - standardises text (trim, upper-case ISO codes)
# - flags real countries vs. regional / income-group aggregates
# - enforces data-quality rules with pipeline expectations
# - joins the two datasets into one clean country x year table
#   with engineered features
# =====================================================================
from pyspark import pipelines as dp
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

# ---------------------------------------------------------------------
# Column selection (raw name -> target type)
# ---------------------------------------------------------------------
CO2_COLUMNS = {
    "population": "BIGINT",
    "gdp": "DOUBLE",                      # international-$ (2011 prices)
    "co2": "DOUBLE",                      # million tonnes
    "co2_per_capita": "DOUBLE",           # tonnes per person
    "coal_co2": "DOUBLE",
    "oil_co2": "DOUBLE",
    "gas_co2": "DOUBLE",
    "cement_co2": "DOUBLE",
    "flaring_co2": "DOUBLE",
    "methane": "DOUBLE",                  # million tonnes CO2-eq
    "nitrous_oxide": "DOUBLE",
    "total_ghg": "DOUBLE",
    "share_global_co2": "DOUBLE",         # percent
    "cumulative_co2": "DOUBLE",
}

ENERGY_COLUMNS = {
    "primary_energy_consumption": "DOUBLE",   # TWh
    "energy_per_capita": "DOUBLE",            # kWh per person
    "fossil_share_energy": "DOUBLE",          # percent of primary energy
    "renewables_share_energy": "DOUBLE",
    "low_carbon_share_energy": "DOUBLE",
    "coal_share_energy": "DOUBLE",
    "oil_share_energy": "DOUBLE",
    "gas_share_energy": "DOUBLE",
    "nuclear_share_energy": "DOUBLE",
    "hydro_share_energy": "DOUBLE",
    "solar_share_energy": "DOUBLE",
    "wind_share_energy": "DOUBLE",
    "electricity_generation": "DOUBLE",       # TWh
    "renewables_share_elec": "DOUBLE",        # percent of electricity
    "carbon_intensity_elec": "DOUBLE",        # gCO2 per kWh
}

SHARE_COLUMNS = [c for c in ENERGY_COLUMNS if "share" in c]


# ---------------------------------------------------------------------
# Pure transformation functions (kept separate so they can be tested)
# ---------------------------------------------------------------------
def _standardise(df: DataFrame, columns: dict) -> DataFrame:
    """Trim text, normalise ISO codes, safely cast numeric columns."""
    casts = [
        F.expr(f"try_cast(trim({name}) AS {dtype})").alias(name)
        for name, dtype in columns.items()
    ]
    return (
        df.select(
            F.trim("country").alias("country"),
            F.upper(F.trim("iso_code")).alias("iso_code"),
            F.expr("try_cast(trim(year) AS INT)").alias("year"),
            *casts,
            "_source_file",
            "_ingested_at",
        )
        # OWID uses 3-letter ISO codes for countries; aggregates such as
        # "World", "Asia" or "High-income countries" have no code or an
        # OWID_ prefix.
        .withColumn("is_country", F.coalesce(F.col("iso_code").rlike("^[A-Z]{3}$"), F.lit(False)))
        .dropDuplicates(["country", "year"])
    )


def clean_co2(raw: DataFrame) -> DataFrame:
    return _standardise(raw, CO2_COLUMNS)


def clean_energy(raw: DataFrame) -> DataFrame:
    return _standardise(raw, ENERGY_COLUMNS)


def build_country_year(co2: DataFrame, energy: DataFrame) -> DataFrame:
    """Join both datasets for real countries and engineer features."""
    co2_c = co2.filter("is_country").drop("_source_file", "_ingested_at", "is_country")
    energy_c = (
        energy.filter("is_country")
        .drop("_source_file", "_ingested_at", "is_country", "country")
    )
    return (
        co2_c.join(energy_c, on=["iso_code", "year"], how="inner")
        .withColumn("decade", (F.floor(F.col("year") / 10) * 10).cast("int"))
        .withColumn("gdp_per_capita", F.col("gdp") / F.col("population"))
        .withColumn("fossil_co2", F.col("coal_co2") + F.col("oil_co2") + F.col("gas_co2"))
        # Mt CO2 / TWh == kg CO2 per kWh of primary energy
        .withColumn(
            "co2_per_kwh_energy",
            F.when(F.col("primary_energy_consumption") > 0,
                   F.col("co2") / F.col("primary_energy_consumption")),
        )
        .withColumn(
            "energy_transition_stage",
            F.when(F.col("low_carbon_share_energy") >= 40, "Advanced")
            .when(F.col("low_carbon_share_energy") >= 20, "Transitioning")
            .when(F.col("low_carbon_share_energy").isNotNull(), "Fossil-dependent"),
        )
        .withColumn("_processed_at", F.current_timestamp())
    )


# ---------------------------------------------------------------------
# Data-quality rules (pipeline expectations)
# ---------------------------------------------------------------------
CO2_DROP_RULES = {
    "valid_country": "country IS NOT NULL AND country <> ''",
    "valid_year": "year IS NOT NULL AND year BETWEEN 1750 AND 2100",
    "non_negative_co2": "co2 IS NULL OR co2 >= 0",
    "positive_population": "population IS NULL OR population > 0",
}

ENERGY_DROP_RULES = {
    "valid_country": "country IS NOT NULL AND country <> ''",
    "valid_year": "year IS NOT NULL AND year BETWEEN 1900 AND 2100",
    "non_negative_energy": "primary_energy_consumption IS NULL OR primary_energy_consumption >= 0",
    # shares are percentages; allow a small tolerance for rounding
    **{f"{c}_in_range": f"{c} IS NULL OR ({c} >= 0 AND {c} <= 100.5)" for c in SHARE_COLUMNS},
}

COUNTRY_YEAR_RULES_DROP = {
    "has_co2": "co2 IS NOT NULL",
    "has_energy": "primary_energy_consumption IS NOT NULL AND primary_energy_consumption > 0",
}
COUNTRY_YEAR_RULES_WARN = {
    # tracked in the event log but rows are kept
    "has_population": "population IS NOT NULL",
    "has_gdp": "gdp IS NOT NULL",
}


# ---------------------------------------------------------------------
# Pipeline datasets
# ---------------------------------------------------------------------
@dp.materialized_view(
    name="silver_co2",
    comment="Typed and validated CO2 emissions per country/region and year.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(CO2_DROP_RULES)
def silver_co2():
    return clean_co2(spark.read.table("bronze_co2"))


@dp.materialized_view(
    name="silver_energy",
    comment="Typed and validated energy-mix data per country/region and year.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(ENERGY_DROP_RULES)
def silver_energy():
    return clean_energy(spark.read.table("bronze_energy"))


@dp.materialized_view(
    name="silver_country_year",
    comment="CO2 + energy joined for real countries, one row per country and year, with engineered features.",
    table_properties={"quality": "silver"},
)
@dp.expect_all_or_drop(COUNTRY_YEAR_RULES_DROP)
@dp.expect_all(COUNTRY_YEAR_RULES_WARN)
def silver_country_year():
    return build_country_year(spark.read.table("silver_co2"), spark.read.table("silver_energy"))
