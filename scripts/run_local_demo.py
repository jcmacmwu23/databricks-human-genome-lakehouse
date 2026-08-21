#!/usr/bin/env python3
"""Run the portfolio medallion pipeline locally with PySpark.

This mirrors the DLT pipeline's Bronze -> Silver -> Gold behavior using the
synthetic VCF in ``data/sample``. It deliberately avoids Glow and DLT so the
same project can be demonstrated without a Databricks workspace.
"""

from __future__ import annotations

import argparse
import json
import shutil
from datetime import datetime, timezone
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T


CANONICAL_CONTIG = r"^(chr)?([1-9]|1[0-9]|2[0-2]|X|Y|M|MT)$"

GENOTYPE_SCHEMA = T.StructType(
    [
        T.StructField("sampleId", T.StringType(), nullable=False),
        T.StructField("calls", T.ArrayType(T.IntegerType(), containsNull=False), nullable=False),
        T.StructField("depth", T.IntegerType(), nullable=False),
        T.StructField("conditionalQuality", T.IntegerType(), nullable=False),
    ]
)

BRONZE_SCHEMA = T.StructType(
    [
        T.StructField("contigName", T.StringType(), nullable=False),
        T.StructField("start", T.LongType(), nullable=False),
        T.StructField("end", T.LongType(), nullable=False),
        T.StructField("referenceAllele", T.StringType(), nullable=False),
        T.StructField("alternateAlleles", T.ArrayType(T.StringType(), containsNull=False), nullable=False),
        T.StructField("qual", T.DoubleType(), nullable=False),
        T.StructField("filters", T.ArrayType(T.StringType(), containsNull=False), nullable=False),
        T.StructField("genotypes", T.ArrayType(GENOTYPE_SCHEMA, containsNull=False), nullable=False),
        T.StructField("_source_file", T.StringType(), nullable=False),
        T.StructField("_ingested_at", T.TimestampType(), nullable=False),
    ]
)


def parse_vcf(path: Path) -> tuple[list[str], list[dict[str, object]]]:
    """Parse just the VCF fields used by the portfolio pipeline."""
    samples: list[str] = []
    sites: list[dict[str, object]] = []
    ingested_at = datetime.now(timezone.utc).replace(tzinfo=None)

    with path.open(encoding="utf-8") as vcf:
        for line in vcf:
            line = line.rstrip("\n")
            if line.startswith("#CHROM"):
                samples = line.split("\t")[9:]
                continue
            if line.startswith("#"):
                continue

            fields = line.split("\t")
            format_names = fields[8].split(":")
            genotypes = []
            for sample_id, raw_genotype in zip(samples, fields[9:], strict=True):
                values = dict(zip(format_names, raw_genotype.split(":"), strict=True))
                calls = [-1, -1] if values["GT"] in {"./.", "."} else [int(x) for x in values["GT"].replace("|", "/").split("/")]
                genotypes.append(
                    {
                        "sampleId": sample_id,
                        "calls": calls,
                        "depth": int(values.get("DP", 0) or 0),
                        "conditionalQuality": int(values.get("GQ", 0) or 0),
                    }
                )

            pos_1based = int(fields[1])
            sites.append(
                {
                    "contigName": fields[0],
                    "start": pos_1based - 1,
                    "end": pos_1based - 1 + len(fields[3]),
                    "referenceAllele": fields[3],
                    "alternateAlleles": fields[4].split(","),
                    "qual": float(fields[5]),
                    "filters": [] if fields[6] in {"PASS", "."} else fields[6].split(";"),
                    "genotypes": genotypes,
                    "_source_file": str(path.resolve()),
                    "_ingested_at": ingested_at,
                }
            )
    return samples, sites


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the local PySpark genome lakehouse demo.")
    parser.add_argument("--input", type=Path, default=Path("data/sample/cohort.vcf"))
    parser.add_argument("--output", type=Path, default=Path("local_output"))
    args = parser.parse_args()

    input_path = args.input.resolve()
    output_path = args.output.resolve()
    if not input_path.exists():
        raise FileNotFoundError(f"VCF input not found: {input_path}")
    if output_path.exists():
        shutil.rmtree(output_path)

    spark = (
        SparkSession.builder.appName("genome-lakehouse-local")
        # Keep the laptop/container demo within a small Docker memory allocation.
        .master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    _, sites = parse_vcf(input_path)
    bronze = spark.createDataFrame(sites, schema=BRONZE_SCHEMA)
    bronze.write.mode("overwrite").parquet(str(output_path / "bronze_vcf_raw"))

    # Split every ALT into a biallelic projection, matching Glow's role in Silver.
    split = bronze.select("*", F.posexplode("alternateAlleles").alias("alt_offset", "alternateAllele"))
    exploded = split.withColumn("gt", F.explode("genotypes"))
    silver_candidates = exploded.select(
        "contigName",
        F.col("start").alias("pos_0based"),
        "end",
        "referenceAllele",
        "alternateAllele",
        "qual",
        "filters",
        F.col("gt.sampleId").alias("sample_id"),
        # Calls for other ALT alleles become missing in this biallelic projection.
        F.expr("transform(gt.calls, c -> CASE WHEN c = 0 THEN 0 WHEN c = alt_offset + 1 THEN 1 ELSE -1 END)").alias("calls"),
        F.col("gt.depth").alias("depth"),
        F.col("gt.conditionalQuality").alias("genotype_quality"),
        "_source_file",
        "_ingested_at",
    ).withColumn("is_variant", F.expr("exists(calls, c -> c > 0)")) \
     .withColumn("is_called", F.expr("forall(calls, c -> c >= 0)"))

    invalid_contigs = silver_candidates.filter(~F.col("contigName").rlike(CANONICAL_CONTIG)).count()
    if invalid_contigs:
        raise ValueError(f"Silver valid_contig expectation failed for {invalid_contigs} rows")

    qc_summary = {
        "bronze_variant_sites": bronze.count(),
        "silver_candidates": silver_candidates.count(),
        "dropped_non_pass_filter": silver_candidates.filter(
            ~(F.size("filters").eqNullSafe(0) | F.array_contains("filters", "PASS"))
        ).count(),
        "dropped_low_qual": silver_candidates.filter(F.col("qual") < 30).count(),
        "dropped_low_depth": silver_candidates.filter(F.col("is_called") & (F.col("depth") < 10)).count(),
        "tracked_low_gq": silver_candidates.filter(F.col("is_called") & (F.col("genotype_quality") < 20)).count(),
    }

    silver = silver_candidates.filter(
        (F.size("filters") == 0) | F.array_contains("filters", "PASS")
    ).filter(F.col("qual") >= 30).filter(~F.col("is_called") | (F.col("depth") >= 10))
    silver.write.mode("overwrite").parquet(str(output_path / "silver_variant_genotypes"))
    qc_summary["silver_rows"] = silver.count()

    per_gt = silver.select(
        "contigName",
        "pos_0based",
        "referenceAllele",
        "alternateAllele",
        F.size(F.expr("filter(calls, c -> c > 0)")).alias("alt_alleles"),
        F.size(F.expr("filter(calls, c -> c >= 0)")).alias("called_alleles"),
    )
    allele_frequency = per_gt.groupBy(
        "contigName", "pos_0based", "referenceAllele", "alternateAllele"
    ).agg(
        F.sum("alt_alleles").alias("AC"),
        F.sum("called_alleles").alias("AN"),
        F.count("*").alias("n_samples"),
    ).withColumn("AF", F.when(F.col("AN") > 0, F.col("AC") / F.col("AN")))
    allele_frequency.write.mode("overwrite").parquet(str(output_path / "gold_allele_frequency"))

    is_snv = (F.length("referenceAllele") == 1) & (F.length("alternateAllele") == 1)
    is_transition = F.expr("""
        (referenceAllele='A' AND alternateAllele='G') OR (referenceAllele='G' AND alternateAllele='A') OR
        (referenceAllele='C' AND alternateAllele='T') OR (referenceAllele='T' AND alternateAllele='C')
    """)
    is_het = F.expr("array_contains(calls, 0) AND exists(calls, c -> c > 0)")
    is_hom_alt = F.expr("forall(calls, c -> c > 0)")
    sample_qc = silver.groupBy("sample_id").agg(
        F.count("*").alias("n_calls"),
        F.sum(F.col("is_called").cast("int")).alias("n_called"),
        F.sum(F.col("is_variant").cast("int")).alias("n_variant_calls"),
        F.avg("depth").alias("mean_depth"),
        F.avg("genotype_quality").alias("mean_gq"),
        F.sum((is_snv & is_transition).cast("int")).alias("n_transitions"),
        F.sum((is_snv & ~is_transition).cast("int")).alias("n_transversions"),
        F.sum(is_het.cast("int")).alias("n_het"),
        F.sum(is_hom_alt.cast("int")).alias("n_hom_alt"),
    ).withColumn("ts_tv_ratio", F.when(F.col("n_transversions") > 0, F.col("n_transitions") / F.col("n_transversions"))) \
     .withColumn("het_hom_ratio", F.when(F.col("n_hom_alt") > 0, F.col("n_het") / F.col("n_hom_alt"))) \
     .withColumn("call_rate", F.when(F.col("n_calls") > 0, F.col("n_called") / F.col("n_calls")))
    sample_qc.write.mode("overwrite").parquet(str(output_path / "gold_sample_qc"))

    with (output_path / "qc_summary.json").open("w", encoding="utf-8") as summary_file:
        json.dump(qc_summary, summary_file, indent=2)

    print(json.dumps(qc_summary, indent=2))
    print(f"Local Bronze, Silver, and Gold Parquet marts written to: {output_path}")
    spark.stop()


if __name__ == "__main__":
    main()
