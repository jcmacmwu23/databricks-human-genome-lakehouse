# Setup — auth & phased apply

## 1. AWS credentials
Point Terraform at AWS account **542337759160** (or your chosen account):
```bash
export AWS_PROFILE=your-profile-for-542337759160
export AWS_REGION=us-west-1
aws sts get-caller-identity      # verify account (542337759160) + region (us-west-1)
```

## 2. Databricks account-level auth (for the workspace / MWS resources)
Create an **account-level OAuth service principal** in the Databricks account console
(User management → Service principals → generate OAuth secret) with account-admin, then:
```bash
export DATABRICKS_ACCOUNT_ID="xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx"
export TF_VAR_databricks_account_id="$DATABRICKS_ACCOUNT_ID"
export DATABRICKS_CLIENT_ID="<oauth-sp-client-id>"
export DATABRICKS_CLIENT_SECRET="<oauth-sp-secret>"
# Layer 3 also needs the SP's client id as a TF var (to grant it workspace ADMIN):
export TF_VAR_databricks_client_id="$DATABRICKS_CLIENT_ID"
```
> Do not paste these into chat or commit them. `*.tfvars` and `.env` are gitignored.

## 3. Apply — phased (Layer 2 then Layer 3)
The workspace-scoped provider needs `workspace_url`, which exists only after the
workspace is created. So on a clean run, build the workspace first, then the rest:
```bash
cd infra
terraform init
terraform apply -target=databricks_mws_workspaces.this   # Layer 2
terraform apply                                           # Layers 3+
terraform output vcf_landing_uri
```
After the first full apply, plain `terraform apply` works for all future changes.

## 4. Phased apply (why two steps)
The `databricks` provider has two scopes (see architecture.md §5). Layer 2 uses the
**account** host to create the workspace. Layers 3–7 (Unity Catalog, DLT pipeline, job)
use the **workspace** host, which only exists after Layer 2 finishes. When we add those,
we configure a second provider aliased to `databricks.workspace` pointed at the
`workspace_url` output, and apply in that order (or with `-target` on first run).

## Teardown (stop the meter)
```bash
terraform destroy
```
