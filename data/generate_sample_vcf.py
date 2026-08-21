#!/usr/bin/env python3
"""Generate a small synthetic multi-sample VCF for the genome lakehouse pipeline.

Deterministic (seeded). Deliberately seeded with edge cases that exercise every
stage of the pipeline:

  * multi-allelic site           -> Glow split_multiallelics (silver)
  * indel (deletion)             -> non-SNV path in sample_qc (gold)
  * transitions & transversions  -> Ts/Tv ratio (gold)
  * FILTER != PASS               -> expect_or_drop("pass_filter")  (silver)
  * QUAL < 30                    -> expect_or_drop("min_qual")     (silver)
  * called genotype DP < 10      -> expect_or_drop("min_depth")    (silver)
  * called genotype GQ < 20      -> expect("min_gq") tracked, kept (silver)
  * missing genotype ./.         -> is_called = false              (silver)

Usage:  python3 generate_sample_vcf.py > sample/cohort.vcf
"""
import random
import sys

random.seed(42)

SAMPLES = ["SAMPLE_A", "SAMPLE_B", "SAMPLE_C", "SAMPLE_D"]
BASES = ["A", "C", "G", "T"]
TRANSITION = {"A": "G", "G": "A", "C": "T", "T": "C"}
# GRCh38 contig lengths (only the contigs we emit)
CONTIGS = {"chr1": 248956422, "chr2": 242193529, "chrX": 156040895}


def genotype(gt, dp, gq):
    return f"{gt}:{dp}:{gq}"


def random_call(allow_missing=True):
    """A plausible per-sample GT:DP:GQ, occasionally hitting QC edge cases."""
    r = random.random()
    if allow_missing and r < 0.06:
        return genotype("./.", random.randint(0, 4), 0)  # missing
    r = random.random()
    if r < 0.10:  # low-depth called genotype (will be dropped by min_depth)
        return genotype(random.choice(["0/1", "1/1"]), random.randint(2, 9), random.randint(20, 60))
    if r < 0.20:  # low-GQ called genotype (tracked, kept)
        return genotype(random.choice(["0/1", "1/1"]), random.randint(12, 40), random.randint(8, 19))
    # normal call
    gt = random.choices(["0/0", "0/1", "1/1"], weights=[0.35, 0.45, 0.20])[0]
    return genotype(gt, random.randint(12, 60), random.randint(25, 99))


def snv_records(contig, n):
    """n random SNV sites on a contig with increasing positions."""
    recs = []
    pos = random.randint(100_000, 200_000)
    for i in range(n):
        pos += random.randint(500, 5000)
        ref = random.choice(BASES)
        # ~2:1 transition:transversion so Ts/Tv lands near the genome-wide ~2.1
        if random.random() < 0.66:
            alt = TRANSITION[ref]
        else:
            alt = random.choice([b for b in BASES if b != ref and b != TRANSITION[ref]])
        qual = round(random.uniform(30, 900), 1)
        calls = "\t".join(random_call() for _ in SAMPLES)
        recs.append(
            f"{contig}\t{pos}\t.\t{ref}\t{alt}\t{qual}\tPASS\tDP={random.randint(40, 300)}\tGT:DP:GQ\t{calls}"
        )
    return recs


def header():
    lines = [
        "##fileformat=VCFv4.2",
        "##source=genome-lakehouse-synthetic-generator",
        '##FILTER=<ID=PASS,Description="All filters passed">',
        '##FILTER=<ID=LowQual,Description="Low quality site">',
        '##INFO=<ID=DP,Number=1,Type=Integer,Description="Total site depth">',
        '##FORMAT=<ID=GT,Number=1,Type=String,Description="Genotype">',
        '##FORMAT=<ID=DP,Number=1,Type=Integer,Description="Read depth">',
        '##FORMAT=<ID=GQ,Number=1,Type=Integer,Description="Genotype quality">',
    ]
    for name, length in CONTIGS.items():
        lines.append(f"##contig=<ID={name},length={length}>")
    cols = ["#CHROM", "POS", "ID", "REF", "ALT", "QUAL", "FILTER", "INFO", "FORMAT"] + SAMPLES
    lines.append("\t".join(cols))
    return lines


def edge_case_records():
    """Hand-placed records that guarantee each edge case is present."""
    return [
        # multi-allelic site (two ALT alleles) -> split_multiallelics
        "chr1\t3050000\t.\tA\tG,T\t612.0\tPASS\tDP=180\tGT:DP:GQ\t"
        "0/1:40:80\t1/2:38:75\t0/2:30:60\t0/0:45:90",
        # deletion (indel) -> non-SNV in Ts/Tv accounting
        "chr1\t3100000\t.\tCTG\tC\t455.0\tPASS\tDP=120\tGT:DP:GQ\t"
        "0/1:33:70\t0/0:41:88\t1/1:29:66\t0/1:27:55",
        # FILTER = LowQual -> dropped by pass_filter
        "chr2\t5000000\t.\tG\tA\t510.0\tLowQual\tDP=90\tGT:DP:GQ\t"
        "0/1:35:72\t1/1:31:64\t0/0:40:85\t0/1:28:58",
        # QUAL < 30 -> dropped by min_qual
        "chr2\t5200000\t.\tT\tC\t14.6\tPASS\tDP=25\tGT:DP:GQ\t"
        "0/1:14:33\t0/0:18:40\t0/1:12:28\t0/0:20:44",
        # all-missing site -> is_called = false everywhere
        "chrX\t6000000\t.\tC\tT\t320.0\tPASS\tDP=10\tGT:DP:GQ\t"
        "./.:2:0\t./.:1:0\t./.:3:0\t./.:0:0",
    ]


def main():
    out = header()
    out += snv_records("chr1", 12)
    out += snv_records("chr2", 12)
    out += snv_records("chrX", 8)
    out += edge_case_records()
    # sort data rows by contig order then position for a well-formed VCF
    order = {c: i for i, c in enumerate(CONTIGS)}
    head = [l for l in out if l.startswith("#")]
    body = [l for l in out if not l.startswith("#")]
    body.sort(key=lambda l: (order[l.split("\t")[0]], int(l.split("\t")[1])))
    sys.stdout.write("\n".join(head + body) + "\n")


if __name__ == "__main__":
    main()
