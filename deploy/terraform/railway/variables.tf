variable "name" {
  description = "Railway project name."
  type        = string
  default     = "plimsoll-indexer"
}

variable "repository_url" {
  description = "Git repository URL containing this indexer."
  type        = string
  default     = "https://github.com/plimsoll-protocol/plimsoll-indexer"
}

variable "branch" {
  description = "Branch Railway deploys."
  type        = string
  default     = "main"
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

variable "postgres_password" {
  description = "Password for the managed PostgreSQL container."
  type        = string
  sensitive   = true
}

variable "supply_poster_secret" {
  description = "Optional SupplyPoster secret seed. Leave empty for a read-only indexer."
  type        = string
  sensitive   = true
  default     = ""
}

variable "extra_env_vars" {
  description = "Additional Railway environment variables."
  type        = map(string)
  sensitive   = true
  default     = {}
}
