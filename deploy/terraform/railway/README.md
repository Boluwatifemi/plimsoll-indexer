# Railway deployment

This root module provisions an indexer service and PostgreSQL 16 service with a
persistent volume, connects them over Railway's private service network, and
configures `/readyz` as the deployment health check. Railway credentials are
read from `RAILWAY_TOKEN`.

Set the required Terraform variables in an encrypted remote state workspace.
Mainnet requires `STELLAR_RPC_URL` through `extra_env_vars`. Supply posting is
disabled by default; only set `supply_poster_secret` when intended. Terraform
state contains database credentials and secrets even when variables are marked
sensitive, so restrict and encrypt state and never commit state or tfvars files.

```sh
terraform init
terraform plan
terraform apply
```

This module's PostgreSQL container and volume are managed by Railway; review
backup, persistence, network, and plan settings for your production
requirements before applying.
