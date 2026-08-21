# Architecture & Design Notes

Reference doc for the genome lakehouse. Written to double as interview-prep material —
each section explains *what* and *why*, not just *how*.

## 1. Lakehouse fundamentals

- **Delta Lake** = Parquet data files + a `_delta_log/` transaction log. The log is what
  gives ACID, time travel (`VERSION AS OF`), schema enforcement, and `MERGE`/upsert.
- **Managed vs external tables**: managed = Databricks owns the storage lifecycle (drop
  table deletes data); external = data lives at a path you control (drop table keeps data).
  Bronze here is fed from an **external location** (the VCF landing bucket); the pipeline
  tables are **managed** inside Unity Catalog.
- **Unity Catalog (UC)** = the governance layer. Three-level namespace
  `catalog.schema.table` (e.g. `genome_lh.silver.variant_genotypes`). Grants, lineage,
  and external-location/storage-credential objects all live here. One **metastore** per
  region, assigned to the workspace.

## 2. Why VCF needs special handling

VCF is **not** tabular. One physical `.vcf` line describes a site (CHROM, POS, REF, ALT)
that may be **multi-allelic** (several ALT alleles) and carries **per-sample genotype**
data in the FORMAT/sample columns. Two problems to solve in the pipeline:

1. **Parsing** — use **Glow** (`spark.read.format("vcf")`), which yields one row per
   variant site with `genotypes` as an array-of-structs (one struct per sample).
2. **Shape** — analysts want one row per **(variant, sample)**. That means:
   - `split_multiallelics` so each ALT is its own row,
   - `normalize_variant` (left-align + trim against the reference),
   - `explode(genotypes)` to go from array → one row per sample.

## 3. Medallion layers (genomics-specific)

### Bronze — `genome_lh.bronze.vcf_raw`
- **Glow batch read** (`spark.read.format("vcf")`) over the external location, as a
  DLT **materialized view** in triggered mode. Keep the full row + ingestion metadata
  (`_source_file`, `_ingested_at`).
- Minimal expectations: contig non-null, `start >= 0`. Goal = capture, don't judge.
- **Why not Auto Loader?** Auto Loader (`cloudFiles`) can *detect* new files but only
  *parses* json/csv/parquet/avro/orc/text/binaryFile — **not VCF**. Glow parses VCF but
  only as a batch read over a path. At portfolio scale a triggered full-refresh read is
  fine. True incremental would binaryFile-detect new paths, then Glow-read the delta.
- **Runtime gotcha:** Glow (`glow-spark3`) lags the Databricks Runtime. The DLT channel's
  runtime must be a version Glow supports; otherwise pin an older channel, or move bronze
  to a standalone Glow batch **job** writing a Delta table that DLT reads from.

### Silver — `genome_lh.silver.variant_genotypes`
- `split_multiallelics` → `normalize_variant` → `explode(genotypes)`.
- Derive per-genotype fields: `sample_id`, `calls` (allele indices), `depth` (DP),
  `genotype_quality` (GQ), `is_variant` (non-ref call).
- Preserve missing genotypes (`./.`) so downstream marts can calculate **call rate**;
  QC thresholds apply only to called genotypes.
- **Expectations (the QC story):**
  | Expectation | Rule | Action |
  |---|---|---|
  | `valid_filter` | `FILTER = 'PASS'` | `expect_or_drop` |
  | `min_qual` | `QUAL >= 30` | `expect_or_drop` |
  | `min_depth` | `NOT is_called OR depth >= 10` | `expect_or_drop` |
  | `min_gq` | `NOT is_called OR genotype_quality >= 20` | `expect` (track, keep) |
  | `valid_contig` | contig in canonical set | `expect_or_fail` |
- DLT records pass/fail counts per expectation → your "how much did I drop" metric.

### Gold — analytics marts
- `gold.allele_frequency` — per (contig,pos,ref,alt): AC, AN, AF across the cohort.
- `gold.sample_qc` — per sample: call rate, ts/tv ratio, het/hom ratio, mean depth.
- `gold.pathogenic_variants` — silver joined to a ClinVar/annotation table (optional
  stretch), filtered to clinically significant sites.

## 4. Lakeflow Declarative Pipelines (DLT)

- You **declare** tables with `@dlt.table`; the runtime builds the DAG, handles
  incremental compute, checkpointing, and retries. You don't write orchestration glue.
- **Streaming table** (`spark.readStream` + Auto Loader) for append-only ingest;
  **materialized view** for full recompute (aggregations).
- **Expectations** = declarative data-quality constraints: `@dlt.expect` (warn/track),
  `@dlt.expect_or_drop` (drop offending rows), `@dlt.expect_or_fail` (halt pipeline).
- Run in **triggered** mode (batch, cluster spins down after) to control cost, not
  **continuous**.
- Naming note: DLT was rebranded **Lakeflow Declarative Pipelines** (2025). The `dlt`
  Python module still works; newer code uses `from pyspark import pipelines as dp`.

## 5. Terraform provider levels

The `databricks` provider works at two scopes — this trips people up:
- **Account-level** (host `accounts.cloud.databricks.com`): create workspaces, the UC
  metastore, account users/groups. Needs account admin creds.
- **Workspace-level** (host `https://<workspace>.cloud.databricks.com`): clusters,
  notebooks, jobs, DLT pipelines, catalogs/schemas/grants inside UC.

We use provider **aliases** (e.g. `databricks.mws` for account, `databricks.workspace`)
so one `main.tf` can span both, honoring the single-main.tf convention.

## 6. Cost guardrails

- Single-node or autoscale `min_workers = 1`; `autotermination_minutes` on any classic
  cluster.
- DLT triggered mode; schedule the job, don't leave it continuous.
- `terraform destroy` when idle. Glow requires **classic** compute (not serverless-only),
  so watch cluster uptime.
