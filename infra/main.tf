###############################################################################
# Databricks Human Genome Lakehouse
# Layer 2: Workspace provisioning on AWS (account-level "MWS" resources)
#
# Single-file Terraform per portfolio convention. Later layers (Unity Catalog,
# Lakeflow/DLT pipeline, job) are appended below in clearly marked sections and
# applied AFTER the workspace exists (see docs/architecture.md §5 on the two
# provider scopes and the phased apply).
#
# SECRETS: nothing sensitive is hardcoded. Supply auth via environment:
#   AWS:          standard AWS_PROFILE / AWS creds for account 542337759160
#   Databricks:   DATABRICKS_ACCOUNT_ID and an account-level OAuth service
#                 principal ->  export DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET
###############################################################################

terraform {
  required_version = ">= 1.5"

  required_providers {
    aws = {
      source  = "hashicorp/aws"
      version = "~> 5.60"
    }
    databricks = {
      source  = "databricks/databricks"
      version = "~> 1.50"
    }
  }
}

###############################################################################
# Variables
###############################################################################

variable "aws_region" {
  description = "AWS region for the workspace (metastore is per-region). us-west-1 is unused by other projects -> clean isolation."
  type        = string
  default     = "us-west-1"
}

variable "databricks_account_id" {
  description = "Databricks E2 account ID (accounts.cloud.databricks.com)."
  type        = string
  # export TF_VAR_databricks_account_id=... (do not commit)
}

variable "prefix" {
  description = "Name prefix for all resources."
  type        = string
  default     = "genome-lh"
}

variable "workspace_name" {
  description = "Human-readable workspace name."
  type        = string
  default     = "genome-lakehouse"
}

variable "tags" {
  description = "Common resource tags."
  type        = map(string)
  default = {
    project     = "databricks-genome-lakehouse"
    environment = "portfolio"
    owner       = "meiwu"
  }
}

###############################################################################
# Providers
#   aws            -> your AWS account (542337759160), region us-west-1
#   databricks.mws -> Databricks ACCOUNT host (creates the workspace)
###############################################################################

provider "aws" {
  region = var.aws_region
  # credentials from AWS_PROFILE / env
}

provider "databricks" {
  alias      = "mws"
  host       = "https://accounts.cloud.databricks.com"
  account_id = var.databricks_account_id
  # auth from DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET (OAuth SP)
}

###############################################################################
# 1. Cross-account IAM role  (Databricks assumes this to run EC2 in your account)
###############################################################################

# Trust policy: allow the Databricks AWS account to assume this role.
data "databricks_aws_assume_role_policy" "this" {
  external_id = var.databricks_account_id
}

resource "aws_iam_role" "cross_account" {
  name               = "${var.prefix}-crossaccount"
  assume_role_policy = data.databricks_aws_assume_role_policy.this.json
  tags               = var.tags
}

# Permission policy: the EC2/VPC actions Databricks needs (managed-VPC variant).
data "databricks_aws_crossaccount_policy" "this" {}

resource "aws_iam_role_policy" "cross_account" {
  name   = "${var.prefix}-crossaccount-policy"
  role   = aws_iam_role.cross_account.id
  policy = data.databricks_aws_crossaccount_policy.this.json
}

resource "databricks_mws_credentials" "this" {
  provider         = databricks.mws
  account_id       = var.databricks_account_id
  credentials_name = "${var.prefix}-creds"
  role_arn         = aws_iam_role.cross_account.arn
}

###############################################################################
# 2. Root S3 bucket  (workspace internal storage / DBFS root)
###############################################################################

resource "aws_s3_bucket" "root" {
  bucket        = "${var.prefix}-root-${var.databricks_account_id}"
  force_destroy = true # portfolio: allow clean teardown
  tags          = var.tags
}

resource "aws_s3_bucket_public_access_block" "root" {
  bucket                  = aws_s3_bucket.root.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

resource "aws_s3_bucket_versioning" "root" {
  bucket = aws_s3_bucket.root.id
  versioning_configuration {
    status = "Disabled"
  }
}

# Bucket policy that grants the Databricks control plane access to the root bucket.
data "databricks_aws_bucket_policy" "root" {
  bucket = aws_s3_bucket.root.bucket
}

resource "aws_s3_bucket_policy" "root" {
  bucket = aws_s3_bucket.root.id
  policy = data.databricks_aws_bucket_policy.root.json
}

resource "databricks_mws_storage_configurations" "this" {
  provider                   = databricks.mws
  account_id                 = var.databricks_account_id
  storage_configuration_name = "${var.prefix}-storage"
  bucket_name                = aws_s3_bucket.root.bucket
}

###############################################################################
# 3. The workspace  (Databricks-managed VPC — no mws_networks object)
###############################################################################

resource "databricks_mws_workspaces" "this" {
  provider       = databricks.mws
  account_id     = var.databricks_account_id
  workspace_name = var.workspace_name
  aws_region     = var.aws_region

  credentials_id           = databricks_mws_credentials.this.credentials_id
  storage_configuration_id = databricks_mws_storage_configurations.this.storage_configuration_id
}

###############################################################################
# Outputs
###############################################################################

output "workspace_url" {
  description = "Log in / point the workspace-level provider here."
  value       = databricks_mws_workspaces.this.workspace_url
}

output "workspace_id" {
  value = databricks_mws_workspaces.this.workspace_id
}

###############################################################################
# LAYER 3 — Unity Catalog
#   metastore -> storage credential (UC IAM role) -> external location (VCF)
#   -> catalog genome_lh -> schemas bronze/silver/gold
#
# APPLY ORDER: this layer uses the WORKSPACE-scoped provider, which needs the
# workspace_url from Layer 2. On a clean run, target Layer 2 first:
#   terraform apply -target=databricks_mws_workspaces.this
#   terraform apply
###############################################################################

# --- additional variables -----------------------------------------------------
variable "databricks_client_id" {
  description = "OAuth service-principal application (client) ID. Same value as env DATABRICKS_CLIENT_ID; used to grant it workspace ADMIN."
  type        = string
  # export TF_VAR_databricks_client_id="$DATABRICKS_CLIENT_ID"
}

variable "catalog_name" {
  description = "Unity Catalog catalog for the lakehouse."
  type        = string
  default     = "genome_lh"
}

data "aws_caller_identity" "current" {}

# --- workspace-scoped provider (host known only after Layer 2) -----------------
provider "databricks" {
  alias = "workspace"
  host  = databricks_mws_workspaces.this.workspace_url
  # Auth reuses the same OAuth SP (DATABRICKS_CLIENT_ID / DATABRICKS_CLIENT_SECRET).
  # The SP is granted workspace ADMIN below so UC calls succeed.
}

# --- give the Terraform SP workspace ADMIN (so it can manage UC objects) -------
data "databricks_service_principal" "tf" {
  provider       = databricks.mws
  application_id = var.databricks_client_id
}

resource "databricks_mws_permission_assignment" "tf_admin" {
  provider     = databricks.mws
  workspace_id = databricks_mws_workspaces.this.workspace_id
  principal_id = data.databricks_service_principal.tf.sp_id
  permissions  = ["ADMIN"]
}

# --- metastore (regional; storage-optional — no root bucket needed) ------------
resource "databricks_metastore" "this" {
  provider      = databricks.mws
  name          = "${var.prefix}-metastore-${var.aws_region}"
  region        = var.aws_region
  force_destroy = true
  # No storage_root: external locations supply their own storage. If a metastore
  # already existed in this region you'd use a data source + assignment instead.
}

resource "databricks_metastore_assignment" "this" {
  provider     = databricks.mws
  metastore_id = databricks_metastore.this.id
  workspace_id = databricks_mws_workspaces.this.workspace_id
}

# --- VCF landing bucket (the source path Glow batch-reads from) -----------------
resource "aws_s3_bucket" "landing" {
  bucket        = "${var.prefix}-landing-${var.databricks_account_id}"
  force_destroy = true
  tags          = var.tags
}

resource "aws_s3_bucket_public_access_block" "landing" {
  bucket                  = aws_s3_bucket.landing.id
  block_public_acls       = true
  block_public_policy     = true
  ignore_public_acls      = true
  restrict_public_buckets = true
}

# --- UC storage-credential IAM role (self-assuming) ----------------------------
# Trust policy: Databricks UC master role + the role assuming itself.
# external_id for UC == the Databricks account ID.
data "databricks_aws_unity_catalog_assume_role_policy" "uc" {
  aws_account_id = data.aws_caller_identity.current.account_id
  role_name      = "${var.prefix}-uc-access"
  external_id    = var.databricks_account_id
}

# S3 permission policy scoped to the landing bucket.
data "databricks_aws_unity_catalog_policy" "uc" {
  aws_account_id = data.aws_caller_identity.current.account_id
  bucket_name    = aws_s3_bucket.landing.bucket
  role_name      = "${var.prefix}-uc-access"
}

resource "aws_iam_role" "uc_access" {
  name               = "${var.prefix}-uc-access"
  assume_role_policy = data.databricks_aws_unity_catalog_assume_role_policy.uc.json
  tags               = var.tags
}

resource "aws_iam_policy" "uc_access" {
  name   = "${var.prefix}-uc-access-policy"
  policy = data.databricks_aws_unity_catalog_policy.uc.json
}

resource "aws_iam_role_policy_attachment" "uc_access" {
  role       = aws_iam_role.uc_access.name
  policy_arn = aws_iam_policy.uc_access.arn
}

resource "databricks_storage_credential" "vcf" {
  provider = databricks.workspace
  name     = "${var.prefix}-vcf-cred"
  aws_iam_role {
    role_arn = aws_iam_role.uc_access.arn
  }
  comment    = "UC access to the VCF landing bucket"
  depends_on = [databricks_metastore_assignment.this]
}

# --- external location: the governed doorway to s3://.../vcf/ -------------------
resource "databricks_external_location" "vcf" {
  provider        = databricks.workspace
  name            = "${var.prefix}-vcf-landing"
  url             = "s3://${aws_s3_bucket.landing.bucket}/vcf/"
  credential_name = databricks_storage_credential.vcf.name
  comment         = "VCF/gVCF landing zone for Glow batch ingest"
  depends_on      = [databricks_metastore_assignment.this]
}

# --- catalog + medallion schemas ----------------------------------------------
resource "databricks_catalog" "genome" {
  provider   = databricks.workspace
  name       = var.catalog_name
  comment    = "Human genome lakehouse"
  depends_on = [databricks_metastore_assignment.this]
}

resource "databricks_schema" "bronze" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.genome.name
  name         = "bronze"
  comment      = "Raw ingested VCF"
}

resource "databricks_schema" "silver" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.genome.name
  name         = "silver"
  comment      = "Normalized, QC-gated variant genotypes"
}

resource "databricks_schema" "gold" {
  provider     = databricks.workspace
  catalog_name = databricks_catalog.genome.name
  name         = "gold"
  comment      = "Analytics marts: allele frequency, sample QC, pathogenic"
}

# --- Layer 3 outputs -----------------------------------------------------------
output "vcf_landing_uri" {
  description = "Upload VCFs here for the bronze Glow ingest."
  value       = "s3://${aws_s3_bucket.landing.bucket}/vcf/"
}

output "external_location_name" {
  value = databricks_external_location.vcf.name
}

output "catalog" {
  value = databricks_catalog.genome.name
}

###############################################################################
# LAYER 4 — Bronze DLT pipeline (Glow VCF ingest)
#   uploads pipeline source as a workspace notebook, then defines the Lakeflow
#   Declarative Pipeline. Silver/Gold notebooks are added to library{} blocks in
#   Layers 5-6.
#
# Glow dependency model:
#   - JVM jar  -> spark.jars.packages on the pipeline cluster (below)
#   - Python   -> %pip install glow.py inside the notebook
# GOTCHA: Glow lags Databricks Runtime. If the DLT channel's runtime is newer
#   than Glow supports, pin an older channel or fall back to a Glow batch job for
#   bronze (see docs/architecture.md). Verify glow-spark3 version vs runtime.
###############################################################################

variable "notebook_dir" {
  description = "Workspace folder for uploaded pipeline notebooks."
  type        = string
  default     = "/Shared/genome-lakehouse"
}

variable "glow_maven_coordinate" {
  description = "Glow JVM package for the pipeline cluster."
  type        = string
  default     = "io.projectglow:glow-spark3_2.12:2.0.0"
}

resource "databricks_notebook" "bronze" {
  provider = databricks.workspace
  path     = "${var.notebook_dir}/01_bronze_ingest_vcf"
  language = "PYTHON"
  source   = "${path.module}/../pipelines/01_bronze_ingest_vcf.py"
}

resource "databricks_notebook" "silver" {
  provider = databricks.workspace
  path     = "${var.notebook_dir}/02_silver_variants"
  language = "PYTHON"
  source   = "${path.module}/../pipelines/02_silver_variants.py"
}

resource "databricks_notebook" "gold" {
  provider = databricks.workspace
  path     = "${var.notebook_dir}/03_gold_analytics"
  language = "PYTHON"
  source   = "${path.module}/../pipelines/03_gold_analytics.py"
}

resource "databricks_notebook" "demo_queries" {
  provider = databricks.workspace
  path     = "${var.notebook_dir}/04_demo_queries"
  language = "PYTHON"
  source   = "${path.module}/../notebooks/04_demo_queries.py"
}

resource "databricks_pipeline" "genome" {
  provider    = databricks.workspace
  name        = "${var.prefix}-genome-lakehouse"
  catalog     = databricks_catalog.genome.name
  schema      = "bronze" # default target; tables use schema-qualified names
  channel     = "CURRENT"
  development = true  # fast iteration; flip to false for prompt cluster teardown
  continuous  = false # triggered (batch) mode — controls cost
  photon      = false # Glow compatibility

  configuration = {
    "genome.vcf_path" = databricks_external_location.vcf.url
    "genome.catalog"  = databricks_catalog.genome.name
  }

  cluster {
    label        = "default"
    node_type_id = "m5d.large"
    num_workers  = 1
    spark_conf = {
      "spark.jars.packages" = var.glow_maven_coordinate
    }
    aws_attributes {
      availability    = "SPOT_WITH_FALLBACK"
      first_on_demand = 1
    }
  }

  library {
    notebook {
      path = databricks_notebook.bronze.path
    }
  }
  library {
    notebook {
      path = databricks_notebook.silver.path
    }
  }
  library {
    notebook {
      path = databricks_notebook.gold.path
    }
  }

  depends_on = [
    databricks_schema.bronze,
    databricks_schema.silver,
    databricks_schema.gold,
    databricks_external_location.vcf,
  ]
}

output "pipeline_id" {
  value = databricks_pipeline.genome.id
}

output "demo_notebook_path" {
  description = "Run this notebook after the pipeline finishes to validate and demo the outputs."
  value       = databricks_notebook.demo_queries.path
}

###############################################################################
# LAYER 7 — Orchestration + cost guardrails
#   A job that triggers the DLT pipeline. Shipped PAUSED: the schedule exists but
#   never fires (no DBUs) until you unpause it. Run on demand from the UI/CLI, or
#   unpause for a recurring refresh.
###############################################################################

variable "alert_email" {
  description = "Email for job failure notifications."
  type        = string
  default     = "meiwu123@gmail.com"
}

resource "databricks_job" "genome_refresh" {
  provider = databricks.workspace
  name     = "${var.prefix}-genome-refresh"

  task {
    task_key = "run_pipeline"
    pipeline_task {
      pipeline_id = databricks_pipeline.genome.id
    }
  }

  schedule {
    quartz_cron_expression = "0 0 6 * * ?" # 06:00 daily
    timezone_id            = "America/Los_Angeles"
    pause_status           = "PAUSED" # cost guardrail: unpause when you want it live
  }

  email_notifications {
    on_failure = [var.alert_email]
  }
}

output "job_id" {
  value = databricks_job.genome_refresh.id
}
