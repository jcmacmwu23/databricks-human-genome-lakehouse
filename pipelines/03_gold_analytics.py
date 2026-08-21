# Databricks notebook source
# MAGIC %md
# MAGIC # Gold — analytics marts
# MAGIC Aggregations over silver: cohort allele frequency, per-sample QC, and (optional)
# MAGIC ClinVar-annotated pathogenic variants. Pure Spark — no Glow needed here.

# COMMAND ----------

import dlt
from pyspark.sql import functions as F

# COMMAND ----------


@dlt.table(
    name="gold.allele_frequency",
    comment="Cohort allele frequency per variant: AC, AN, AF.",
    table_properties={"quality": "gold"},
)
def allele_frequency():
    gt = dlt.read("silver.variant_genotypes")
    per_gt = gt.select(
        "contigName",
        "pos_0based",
        "referenceAllele",
        "alternateAllele",
        F.size(F.expr("filter(calls, c -> c > 0)")).alias("alt_alleles"),   # ALT copies
        F.size(F.expr("filter(calls, c -> c >= 0)")).alias("called_alleles"),  # non-missing
    )
    return (
        per_gt.groupBy("contigName", "pos_0based", "referenceAllele", "alternateAllele")
        .agg(
            F.sum("alt_alleles").alias("AC"),
            F.sum("called_alleles").alias("AN"),
            F.count("*").alias("n_samples"),
        )
        .withColumn("AF", F.when(F.col("AN") > 0, F.col("AC") / F.col("AN")))
    )


# COMMAND ----------


@dlt.table(
    name="gold.sample_qc",
    comment="Per-sample QC: depth, Ts/Tv, het/hom ratios.",
    table_properties={"quality": "gold"},
)
def sample_qc():
    gt = dlt.read("silver.variant_genotypes")

    is_snv = (F.length("referenceAllele") == 1) & (F.length("alternateAllele") == 1)
    is_transition = F.expr(
        """
        (referenceAllele='A' AND alternateAllele='G') OR (referenceAllele='G' AND alternateAllele='A') OR
        (referenceAllele='C' AND alternateAllele='T') OR (referenceAllele='T' AND alternateAllele='C')
        """
    )
    is_het = F.expr("array_contains(calls, 0) AND exists(calls, c -> c > 0)")
    is_hom_alt = F.expr("forall(calls, c -> c > 0)")

    return (
        gt.groupBy("sample_id")
        .agg(
            F.count("*").alias("n_calls"),
            F.sum(F.col("is_called").cast("int")).alias("n_called"),
            F.sum(F.col("is_variant").cast("int")).alias("n_variant_calls"),
            F.avg("depth").alias("mean_depth"),
            F.avg("genotype_quality").alias("mean_gq"),
            F.sum((is_snv & is_transition).cast("int")).alias("n_transitions"),
            F.sum((is_snv & ~is_transition).cast("int")).alias("n_transversions"),
            F.sum(is_het.cast("int")).alias("n_het"),
            F.sum(is_hom_alt.cast("int")).alias("n_hom_alt"),
        )
        .withColumn(
            "ts_tv_ratio",
            F.when(F.col("n_transversions") > 0, F.col("n_transitions") / F.col("n_transversions")),
        )
        .withColumn(
            "het_hom_ratio",
            F.when(F.col("n_hom_alt") > 0, F.col("n_het") / F.col("n_hom_alt")),
        )
        .withColumn(
            "call_rate",
            F.when(F.col("n_calls") > 0, F.col("n_called") / F.col("n_calls")),
        )
    )


# COMMAND ----------

# Optional mart: only builds if genome.clinvar_table is set in the pipeline config.
# Expects a Delta table with columns: contigName, pos_0based, referenceAllele,
# alternateAllele, clinical_significance.
CLINVAR_TABLE = spark.conf.get("genome.clinvar_table", "")

if CLINVAR_TABLE:

    @dlt.table(
        name="gold.pathogenic_variants",
        comment="Silver variants annotated with ClinVar clinical significance.",
        table_properties={"quality": "gold"},
    )
    def pathogenic_variants():
        variants = dlt.read("silver.variant_genotypes")
        clinvar = spark.read.table(CLINVAR_TABLE)
        keys = ["contigName", "pos_0based", "referenceAllele", "alternateAllele"]
        return variants.join(clinvar, keys, "inner").filter(
            F.lower("clinical_significance").rlike("pathogenic")
        )
