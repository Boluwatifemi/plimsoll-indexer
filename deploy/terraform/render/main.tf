terraform {
  required_version = ">= 1.5.0"
  required_providers {
    render = {
      source  = "render-oss/render"
      version = "~> 1.9"
    }
  }
}

provider "render" {}

resource "render_postgres" "indexer" {
  name          = var.name
  plan          = var.postgres_plan
  region        = var.region
  version       = "16"
  database_name = "plimsoll"
  database_user = "plimsoll"
}

resource "render_web_service" "indexer" {
  name   = var.name
  plan   = var.web_plan
  region = var.region

  runtime_source = {
    docker = {
      repo_url            = var.repository_url
      branch              = var.branch
      dockerfile_path     = "Dockerfile"
      auto_deploy_trigger = "checksPass"
    }
  }

  health_check_path = "/readyz"
  max_shutdown_delay_seconds = 30

  env_vars = merge({
    DATABASE_URL         = { value = render_postgres.indexer.connection_info.internal_connection_string }
    COVERAGE_LEDGER_ID   = { value = var.coverage_ledger_id }
    REPORTER_REGISTRY_ID = { value = var.reporter_registry_id }
    NETWORK              = { value = var.network }
    ENVIRONMENT          = { value = "production" }
    PORT                 = { value = "8080" }
    METRICS_ENABLED      = { value = "true" }
  }, var.extra_env_vars, var.supply_poster_secret == "" ? {} : {
    SUPPLY_POSTER_SECRET = { value = var.supply_poster_secret }
  })

  depends_on = [render_postgres.indexer]
}
