variable "name" {
  description = "Prefix used for the Render service and database names."
  type        = string
  default     = "plimsoll-indexer"
}

variable "repository_url" {
  description = "Git repository URL containing this indexer."
  type        = string
  default     = "https://github.com/plimsoll-protocol/plimsoll-indexer"
}

variable "branch" {
  description = "Branch Render deploys."
  type        = string
  default     = "main"
}

variable "region" {
  description = "Render region shared by the service and database."
  type        = string
  default     = "oregon"
}

variable "web_plan" {
  description = "Render web service plan; use a paid plan for production availability."
  type        = string
  default     = "standard"
}

variable "postgres_plan" {
  description = "Render Postgres plan; select a persistent paid plan for production."
  type        = string
  default     = "basic_256mb"
}

variable "network" {
  description = "Stellar network preset."
  type        = string
  default     = "mainnet"
  validation {
    condition     = contains(["mainnet", "testnet"], var.network)
    error_message = "network must be mainnet or testnet."
  }
}

variable "coverage_ledger_id" {
  description = "Coverage contract ID for the selected Stellar network."
  type        = string
}

variable "reporter_registry_id" {
  description = "Reporter registry contract ID for the selected Stellar network."
  type        = string
}

variable "supply_poster_secret" {
  description = "Optional SupplyPoster secret seed. Leave empty for a read-only indexer."
  type        = string
  sensitive   = true
  default     = ""
}

variable "extra_env_vars" {
  description = "Additional Render environment variables as name-to-value objects."
  type        = map(object({ value = string }))
  sensitive   = true
  default     = {}
}
