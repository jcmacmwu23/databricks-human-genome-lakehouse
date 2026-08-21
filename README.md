# Databricks Human Genome Lakehouse

**[View the live recruiter demo](https://jcmacmwu23.github.io/databricks-human-genome-lakehouse/)**

> A scientist needs to turn thousands of raw variant calls across many samples into trustworthy, comparable answers — which calls are real, how common each variant is, and which ones bear on health — without inspecting every one by hand.

This project meets that need with a **Databricks lakehouse on AWS**: **Glow** parses raw VCFs into query-ready **Delta** tables so the scientist works with structured variants instead of files; a **Lakeflow Declarative Pipeline** advances the data through **bronze → silver → gold**, and its **expectations** enforce the QC judgments (FILTER, QUAL, depth, genotype quality) automatically, so untrustworthy calls are quarantined and *counted* rather than eyeballed; **Unity Catalog** governs who can see which data; the gold marts answer the "how common" and "which ones matter" questions directly (allele frequency, per-sample QC, pathogenic variants); and **Terraform** makes the whole environment reproducible and disposable.

A production-shaped **Databricks lakehouse on AWS** that ingests **VCF variant-call data**
through a **Lakeflow Declarative Pipeline** (formerly Delta Live Tables / DLT) using a
**medallion architecture** (bronze → silver → gold), with data-quality **expectations**
acting as automated genomic QC gates.

Provisioned end-to-end with **Terraform** (`aws` + `databricks` providers).

---

## Why this project

Genomics is an unusually good fit for the declarative-pipeline + data-quality story:
VCF quality controls (`FILTER=PASS`, `QUAL`, read depth `DP`, genotype quality `GQ`)
map cleanly onto DLT expectations. The pipeline enforces those gates automatically and
reports how many variant calls were dropped — a concrete, defensible data-engineering
narrative for biotech / health-tech interviews.

## Architecture

```
                 AWS S3 (VCF landing)                 Databricks Workspace (AWS)
            ┌───────────────────────────┐        ┌───────────────────────────────────┐
  *.vcf.gz  │  s3://…/landing/vcf/       │        │  Unity Catalog                    │
  ────────► │                           │        │  genome_lh.{bronze,silver,gold}   │
            └────────────┬──────────────┘        │                                   │
                         │  Glow batch read (triggered)                               │
                         ▼                        │   Lakeflow Declarative Pipeline    │
            ┌──────────────────────────────────────────────────────────────────────┐ │
            │  BRONZE  raw variant calls  (Glow spark.read.format("vcf"))           │ │
            │     ▼   expectations: schema present, contig/pos valid                │ │
            │  SILVER  normalized + multiallelic-split + genotypes exploded         │ │
            │     ▼   expectations: PASS filter, QUAL≥30, DP≥10, GQ≥20 (drop/quar.) │ │
            │  GOLD   allele-frequency mart · per-sample QC · pathogenic variants   │ │
            └──────────────────────────────────────────────────────────────────────┘ │
            └───────────────────────────────────────────────────────────────────────┘
```

## Tech stack

| Layer | Choice |
|---|---|
| Cloud | AWS (workspace, S3, cross-account IAM, VPC) |
| Platform | Databricks (Unity Catalog metastore) |
| Table format | Delta Lake |
| Ingestion / VCF parsing | [Project Glow](https://projectglow.io) batch read (`spark.read.format("vcf")`) |
| Transform/orchestration | Lakeflow Declarative Pipelines (DLT) |
| IaC | Terraform (`databricks` + `aws` providers) |

## Repo layout

```
infra/        Terraform — workspace, Unity Catalog, external location, DLT pipeline, job
pipelines/    DLT source: 01_bronze, 02_silver, 03_gold + config
notebooks/    workspace demo notebook for validating bronze / silver / gold outputs
data/sample/  small sample VCF for local reasoning (not the production source)
docs/         architecture.md and design notes
```

## Cost note (read before `apply`)

This is **not** AWS Free Tier. A Databricks workspace bills **DBUs + EC2** whenever compute
runs. Guardrails used here: small single-node / autoscaling-min clusters, **auto-termination**,
DLT in *triggered* (not continuous) mode, and teardown via `terraform destroy` when idle.

## Status

- [x] 1. Repo skeleton + architecture doc
- [x] 2. Terraform foundation (workspace on AWS) — `infra/main.tf`
- [x] 3. Unity Catalog (metastore, external location, catalog/schemas) — `infra/main.tf` Layer 3
- [x] 4. Bronze DLT (Glow VCF batch ingest) — `pipelines/01_bronze_ingest_vcf.py`
- [x] 5. Silver DLT (normalize + QC expectations) — `pipelines/02_silver_variants.py`
- [x] 6. Gold DLT (allele-freq / QC / pathogenic marts) — `pipelines/03_gold_analytics.py`
- [x] 7. Orchestration + cost guardrails — `infra/main.tf` Layer 7 (job, paused)

## Run Locally (No AWS or Databricks Required)

The production source under `pipelines/` targets Databricks Lakeflow and Glow. For a
portfolio demo on a laptop, the local runner applies the same medallion stages and
Silver QC rules to the synthetic VCF, using only PySpark:

```bash
python3 -m pip install -r requirements-local.txt
python3 scripts/run_local_demo.py
```

If you already use the local `jupyterlab:4.0.2-spark-3.4.1` Docker image for
PySpark practice, no installation is needed. From the repository root, run:

```bash
bash scripts/run_local_demo_docker.sh
```

It writes local Parquet marts to `local_output/`:

| Stage | Local output |
|---|---|
| Bronze | `bronze_vcf_raw/` |
| Silver | `silver_variant_genotypes/` |
| Gold | `gold_allele_frequency/`, `gold_sample_qc/` |
| QC audit | `qc_summary.json` |

The runner deletes and recreates `local_output/` on each run. It is intentionally
ignored by Git because it is generated from the synthetic input.
