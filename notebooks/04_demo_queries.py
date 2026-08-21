# Databricks notebook source
# MAGIC %md
# MAGIC # Demo Queries — Genome Lakehouse
# MAGIC
# MAGIC Run this notebook after the Lakeflow pipeline completes successfully.
# MAGIC It gives you a quick portfolio-ready walkthrough of the bronze, silver,
# MAGIC and gold outputs without having to write queries live in an interview.

# COMMAND ----------

CATALOG = spark.conf.get("genome.catalog", "genome_lh")

BRONZE = f"{CATALOG}.bronze.vcf_raw"
SILVER = f"{CATALOG}.silver.variant_genotypes"
GOLD_AF = f"{CATALOG}.gold.allele_frequency"
GOLD_QC = f"{CATALOG}.gold.sample_qc"

# COMMAND ----------

display(spark.sql(f"SHOW TABLES IN {CATALOG}.bronze"))
display(spark.sql(f"SHOW TABLES IN {CATALOG}.silver"))
display(spark.sql(f"SHOW TABLES IN {CATALOG}.gold"))

# COMMAND ----------

# Bronze: raw parsed VCF rows with provenance metadata.
display(
    spark.sql(
        f"""
        SELECT contigName, start, referenceAllele, alternateAlleles, filters, _source_file, _ingested_at
        FROM {BRONZE}
        ORDER BY contigName, start
        LIMIT 20
        """
    )
)

# COMMAND ----------

# Silver: one row per (variant, sample), with QC-derived fields.
display(
    spark.sql(
        f"""
        SELECT
          contigName,
          pos_0based,
          referenceAllele,
          alternateAllele,
          sample_id,
          calls,
          depth,
          genotype_quality,
          is_called,
          is_variant
        FROM {SILVER}
        ORDER BY contigName, pos_0based, sample_id
        LIMIT 30
        """
    )
)

# COMMAND ----------

# Demonstrate that missing genotypes are preserved for call-rate calculations.
display(
    spark.sql(
        f"""
        SELECT sample_id, COUNT(*) AS missing_genotypes
        FROM {SILVER}
        WHERE NOT is_called
        GROUP BY sample_id
        ORDER BY missing_genotypes DESC, sample_id
        """
    )
)

# COMMAND ----------

# Gold allele frequency mart.
display(
    spark.sql(
        f"""
        SELECT contigName, pos_0based, referenceAllele, alternateAllele, AC, AN, AF, n_samples
        FROM {GOLD_AF}
        ORDER BY AF DESC, contigName, pos_0based
        LIMIT 20
        """
    )
)

# COMMAND ----------

# Gold sample QC mart.
display(
    spark.sql(
        f"""
        SELECT sample_id, n_calls, n_called, call_rate, mean_depth, mean_gq, ts_tv_ratio, het_hom_ratio
        FROM {GOLD_QC}
        ORDER BY sample_id
        """
    )
)
