# Render deployment

This root module provisions a Render web service and same-region PostgreSQL
database, configures `/readyz` for deploy health checks, and connects them over
Render's private network. Render credentials are read from `RENDER_API_KEY`.

Create a `terraform.tfvars` file outside source control, or pass variables
through `-var`/`TF_VAR_*`:

```hcl
coverage_ledger_id   = "C..."
reporter_registry_id = "C..."
network              = "mainnet"
```

Set `TF_VAR_supply_poster_secret` only when supply posting is intended. This
secret is marked sensitive, but Terraform state still contains it: use a
remote encrypted state backend with restricted access. Never commit secrets or
state files. Mainnet also requires `STELLAR_RPC_URL`; add it through
`extra_env_vars`. Review region, plans, RPC configuration, and current provider
pricing before applying.

```sh
terraform init
terraform plan
terraform apply
```
