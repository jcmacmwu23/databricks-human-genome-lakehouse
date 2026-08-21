# Databricks notebook source
# MAGIC %md
# MAGIC # Bronze — raw VCF ingest (Glow)
# MAGIC One row per **variant site**, parsed by Glow. Philosophy: *capture, don't judge* —
# MAGIC keep everything, add ingestion metadata, only the loosest sanity expectations.

# COMMAND ----------

# Glow's Python API (SQL functions + glow.register). The Glow JVM jar is supplied
# to the pipeline cluster via spark.jars.packages (see infra/main.tf Layer 4).
# MAGIC %pip install glow.py==2.0.0

# COMMAND ----------

import dlt
import glow
from pyspark.sql import functions as F

# register Glow's VCF datasource + SQL functions (split_multiallelics, etc.)
spark = glow.register(spark)

# Injected by the DLT pipeline `configuration` block (Terraform).
VCF_PATH = spark.conf.get("genome.vcf_path")  # e.g. s3://genome-lh-landing-<acct>/vcf/

# COMMAND ----------


@dlt.table(
    name="bronze.vcf_raw",
    comment="Raw VCF variant sites parsed by Glow (one row per site).",
    table_properties={"quality": "bronze"},
)
# Loosest possible gates — we want to capture bad data in bronze, not drop it.
@dlt.expect("has_contig", "contigName IS NOT NULL")
@dlt.expect("valid_start", "start >= 0")
def vcf_raw():
    df = (
        spark.read.format("vcf")
        .option("includeSampleIds", True)   # keep per-sample genotype structs
        .option("flattenInfoFields", True)  # INFO -> INFO_* columns
        .load(VCF_PATH)
    )
    return (
        df.withColumn("_source_file", F.input_file_name())
        .withColumn("_ingested_at", F.current_timestamp())
    )
