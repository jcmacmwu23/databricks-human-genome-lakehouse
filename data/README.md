# Sample data

`sample/cohort.vcf` — a tiny **synthetic** 4-sample VCF (37 sites, GRCh38 contigs
chr1/chr2/chrX) used to exercise the pipeline end to end. Fully synthetic, no real
genomic data. Regenerate deterministically:

```bash
python3 generate_sample_vcf.py > sample/cohort.vcf
```

## What it exercises

| Feature | Where it's tested |
|---|---|
| Multi-allelic site (`A -> G,T`) | Glow `split_multiallelics` (silver) |
| Deletion (`CTG -> C`) | non-SNV path in Ts/Tv (gold `sample_qc`) |
| `FILTER=LowQual` site | `expect_or_drop("pass_filter")` |
| `QUAL=14.6` site | `expect_or_drop("min_qual")` |
| 9 called genotypes with `DP<10` | `expect_or_drop("min_depth")` |
| 9 called genotypes with `GQ<20` | `expect("min_gq")` — tracked, kept |
| 10 missing `./.` genotypes | preserved as `is_called = false` for call-rate metrics |
| ~2:1 transition:transversion mix | Ts/Tv ratio (gold `sample_qc`) |

## Upload to the landing bucket (after `terraform apply`)

Auto Loader is not used (Glow VCF is batch); the Bronze materialized view reads the
external-location path directly. Just place the file under `vcf/`:

```bash
BUCKET=$(terraform -chdir=../infra output -raw vcf_landing_uri)   # s3://.../vcf/
aws s3 cp sample/cohort.vcf "$BUCKET"
```

Then run the pipeline (triggered): from the Databricks UI (Workflows -> Delta Live
Tables -> genome-lh-genome-lakehouse -> Start) or the CLI.
