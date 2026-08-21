# Databricks notebook source
# MAGIC %md
# MAGIC # Silver — normalized, QC-gated variant genotypes
# MAGIC One row per **(variant, sample)**: split multi-allelic sites, explode genotypes,
# MAGIC then apply data-quality **expectations** as the genomic QC gates.

# COMMAND ----------

# MAGIC %pip install glow.py==2.0.0

# COMMAND ----------

import dlt
import glow
from pyspark.sql import functions as F

spark = glow.register(spark)

# Canonical human contigs (with or without "chr" prefix). Anything else is treated
# as structural corruption and fails the pipeline (expect_or_fail below).
CANONICAL_CONTIG = r"^(chr)?([1-9]|1[0-9]|2[0-2]|X|Y|M|MT)$"

# COMMAND ----------


@dlt.table(
    name="silver.variant_genotypes",
    comment="One row per (variant, sample): multiallelic-split, genotypes exploded, QC-gated.",
    table_properties={"quality": "silver"},
)
# Missing genotypes should survive silver so downstream marts can measure call
# rate explicitly. QC thresholds apply only to called genotypes.
# --- TRACK: keep the row, just count violations ------------------------------
@dlt.expect("min_gq", "NOT is_called OR genotype_quality >= 20")
# --- DROP: quarantine offending rows out of silver ---------------------------
@dlt.expect_or_drop("pass_filter", "size(filters) = 0 OR array_contains(filters, 'PASS')")
@dlt.expect_or_drop("min_qual", "qual >= 30")
@dlt.expect_or_drop("min_depth", "NOT is_called OR depth >= 10")
# --- FAIL: structural violation halts the whole pipeline ----------------------
@dlt.expect_or_fail("valid_contig", f"contigName rlike '{CANONICAL_CONTIG}'")
def variant_genotypes():
    sites = dlt.read("bronze.vcf_raw")

    # 1) split multi-allelic sites -> one ALT per row (Glow re-indexes genotype calls)
    split = glow.transform("split_multiallelics", sites)

    # NOTE: left-align/trim normalization (glow.transform("normalize_variants", ...))
    # needs a reference-genome FASTA on the cluster. Skipped at portfolio scale; add
    # the reference and enable it for production correctness.

    # 2) explode per-sample genotypes -> one row per (variant, sample)
    exploded = split.withColumn("gt", F.explode("genotypes"))

    return exploded.select(
        F.col("contigName"),
        F.col("start").alias("pos_0based"),
        F.col("end"),
        F.col("referenceAllele"),
        F.col("alternateAlleles")[0].alias("alternateAllele"),
        F.col("qual"),
        F.col("filters"),
        F.col("gt.sampleId").alias("sample_id"),
        F.col("gt.calls").alias("calls"),
        F.col("gt.depth").alias("depth"),                       # DP
        F.col("gt.conditionalQuality").alias("genotype_quality"),  # GQ
        F.expr("exists(gt.calls, c -> c > 0)").alias("is_variant"),  # carries a non-ref allele
        F.expr("forall(gt.calls, c -> c >= 0)").alias("is_called"),  # no missing (-1) call
        F.col("_source_file"),
        F.col("_ingested_at"),
    )
