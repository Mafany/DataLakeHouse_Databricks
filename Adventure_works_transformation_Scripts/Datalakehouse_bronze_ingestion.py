# Databricks notebook source
# MAGIC %md
# MAGIC DataLakeHouse_Databricks project, This is the bronze layer
# MAGIC Reading the csv file in the datalakehouse_volume and creating a table in the bronze layer, this  is a 1:1 mapping

# COMMAND ----------

# DBTITLE 1,Bronze Layer Ingestion - Volume CSV to Delta Tables
# =============================================================================
# PURPOSE
# -------
# Read all CSV files from a Unity Catalog Volume and create a corresponding
# Delta table in the Bronze layer.
#
# MAPPING
# -------
# AdventureWorks_Customers.csv  -> bronze.adventureworks_customers
# AdventureWorks_Products.csv   -> bronze.adventureworks_products
# etc.
#
# ASSUMPTIONS
# -----------
# 1. Source files are CSV files.
# 2. One file maps to one Bronze table.
# 3. Bronze schema already exists OR will be created by this notebook.
# 4. Running in Databricks with Unity Catalog enabled.
#
# PURPOSE
# ------
# Enterprise Bronze Ingestion Framework
# =============================================================================

from pyspark.sql.functions import (
    current_timestamp,
    col,
    lit
)

from datetime import datetime


# =============================================================================
# CONFIGURATION
# =============================================================================

CATALOG_NAME = "datalakehouse_catalog"

BRONZE_SCHEMA = "bronze"

SOURCE_VOLUME_PATH = (
    "/Volumes/datalakehouse_catalog/"
    "datalakehouse_schema/"
    "datalakehouse_volume"
)

LOAD_MODE = "overwrite"
# Alternative: "append"


# =============================================================================
# CREATE BRONZE SCHEMA IF IT DOES NOT EXIST
# =============================================================================

spark.sql(f"""
CREATE SCHEMA IF NOT EXISTS {CATALOG_NAME}.{BRONZE_SCHEMA}
""")


# =============================================================================
# DISCOVER FILES IN VOLUME
# =============================================================================

print("=" * 100)
print("DISCOVERING CSV FILES")
print("=" * 100)

all_files = dbutils.fs.ls(SOURCE_VOLUME_PATH)

csv_files = [
    file_info
    for file_info in all_files
    if file_info.name.lower().endswith(".csv")
]

print(f"CSV files discovered: {len(csv_files)}")


# =============================================================================
# INGESTION TRACKING
# =============================================================================

successful_loads = []
failed_loads = []


# =============================================================================
# PROCESS EACH FILE
# =============================================================================

for file_info in csv_files:

    try:

        # ---------------------------------------------------------------------
        # Derive target table name
        # Example:
        # AdventureWorks_Products.csv
        # -> adventureworks_products
        # ---------------------------------------------------------------------

        source_file_name = file_info.name

        table_name = (
            source_file_name
            .replace(".csv", "")
            .replace(" ", "_")
            .lower()
        )

        target_table = (
            f"{CATALOG_NAME}.{BRONZE_SCHEMA}.{table_name}"
        )

        print("\n")
        print("=" * 100)
        print(f"Processing File : {source_file_name}")
        print(f"Target Table    : {target_table}")
        print("=" * 100)

        # ---------------------------------------------------------------------
        # Read CSV
        # ---------------------------------------------------------------------

        df = (
            spark.read
                 .format("csv")
                 .option("header", "true")
                 .option("inferSchema", "true")
                 .option("multiLine", "true")
                 .load(file_info.path)
        )

        # ---------------------------------------------------------------------
        # Add Bronze Metadata Columns
        # Unity Catalog compatible
        # ---------------------------------------------------------------------

        df = (
            df.select(
                "*",
                col("_metadata.file_path").alias("source_file_path"),
                col("_metadata.file_name").alias("source_file_name"),
                col("_metadata.file_size").alias("source_file_size")
            )
            .withColumn(
                "ingestion_timestamp",
                current_timestamp()
            )
        )

        # ---------------------------------------------------------------------
        # Create / Replace Bronze Delta Table
        # ---------------------------------------------------------------------

        (
            df.write
              .format("delta")
              .mode(LOAD_MODE)
              .option("overwriteSchema", "true")
              .saveAsTable(target_table)
        )

        # ---------------------------------------------------------------------
        # Capture row count AFTER write
        # Avoids reading source file twice
        # ---------------------------------------------------------------------

        row_count = spark.table(target_table).count()

        successful_loads.append(
            (
                source_file_name,
                target_table,
                row_count
            )
        )

        print(
            f"SUCCESS -> {row_count:,} rows loaded "
            f"into {target_table}"
        )

    except Exception as ex:

        failed_loads.append(
            (
                file_info.name,
                str(ex)
            )
        )

        print(f"FAILED -> {file_info.name}")
        print(str(ex))


# =============================================================================
# INGESTION SUMMARY
# =============================================================================

print("\n")
print("=" * 100)
print("BRONZE INGESTION SUMMARY")
print("=" * 100)

print(
    f"Successful Loads : {len(successful_loads)}"
)

print(
    f"Failed Loads     : {len(failed_loads)}"
)

# -----------------------------------------------------------------------------
# Successful Loads
# -----------------------------------------------------------------------------

if successful_loads:

    print("\nSUCCESSFUL TABLES")
    print("-" * 100)

    for file_name, table_name, row_count in successful_loads:

        print(
            f"{file_name:<40}"
            f" -> "
            f"{table_name:<70}"
            f" Rows={row_count:,}"
        )

# -----------------------------------------------------------------------------
# Failed Loads
# -----------------------------------------------------------------------------

if failed_loads:

    print("\nFAILED FILES")
    print("-" * 100)

    for file_name, error_message in failed_loads:

        print(f"\nFile : {file_name}")
        print(f"Error: {error_message}")


# =============================================================================
# DISPLAY CREATED TABLES
# =============================================================================

print("\n")
print("=" * 100)
print("BRONZE TABLES CREATED")
print("=" * 100)

display(
    spark.sql(
        f"""
        SHOW TABLES IN {CATALOG_NAME}.{BRONZE_SCHEMA}
        """
    )
)

# COMMAND ----------

#verify that the table was created,  test  each table using the spark.sql() method
# and the display() function to display the contents of the table
# DBTITLE 1,Verify Tables
for table in spark.catalog.listTables(f"{CATALOG_NAME}.{BRONZE_SCHEMA}"):
    print(table.name)
    display(spark.sql(f"SELECT * FROM {CATALOG_NAME}.{BRONZE_SCHEMA}.{table.name}"))
