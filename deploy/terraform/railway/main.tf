terraform {
  required_version = ">= 1.5.0"
  required_providers {
    railway = {
      source  = "terraform-community-providers/railway"
      version = "~> 0.6"
    }
  }
}

provider "railway" {}

resource "railway_project" "indexer" {
  name        = var.name
  description = "Plimsoll indexer and PostgreSQL"
  private     = true
}

resource "railway_service" "postgres" {
  name                      = "Postgres"
  project_id                = railway_project.indexer.id
  source_image              = "postgres:16"
  restart_policy_type       = "ON_FAILURE"
  restart_policy_max_retries = 10
  volume = {
    name       = "postgres-data"
    mount_path = "/var/lib/postgresql/data"
  }
}

resource "railway_service" "indexer" {
  name                = "plimsoll-indexer"
  project_id          = railway_project.indexer.id
  source_repo         = var.repository_url
  source_repo_branch  = var.branch
  dockerfile_path     = "Dockerfile"
  healthcheck_path    = "/readyz"
  healthcheck_timeout = 300
  restart_policy_type        = "ON_FAILURE"
  restart_policy_max_retries = 10
}

locals {
  indexer_variables = merge({
    DATABASE_URL         = "postgresql://${"$"}{{Postgres.POSTGRES_USER}}:${"$"}{{Postgres.POSTGRES_PASSWORD}}@${"$"}{{Postgres.RAILWAY_PRIVATE_DOMAIN}}:5432/${"$"}{{Postgres.POSTGRES_DB}}"
    COVERAGE_LEDGER_ID   = var.coverage_ledger_id
    REPORTER_REGISTRY_ID = var.reporter_registry_id
    NETWORK              = var.network
    ENVIRONMENT          = "production"
    METRICS_ENABLED      = "true"
  }, var.extra_env_vars, var.supply_poster_secret == "" ? {} : {
    SUPPLY_POSTER_SECRET = var.supply_poster_secret
  })
}

resource "railway_variable" "postgres" {
  for_each = {
    POSTGRES_DB       = "plimsoll"
    POSTGRES_USER     = "plimsoll"
    POSTGRES_PASSWORD = var.postgres_password
  }
  name           = each.key
  value          = each.value
  environment_id = railway_project.indexer.default_environment.id
  service_id     = railway_service.postgres.id
}

resource "railway_variable" "indexer" {
  for_each       = local.indexer_variables
  name           = each.key
  value          = each.value
  environment_id = railway_project.indexer.default_environment.id
  service_id     = railway_service.indexer.id
}
