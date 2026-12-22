output "service_url" {
  description = "Public HTTPS URL for the indexer."
  value       = render_web_service.indexer.url
}

output "database_internal_connection_string" {
  description = "Private database URL; sensitive and accessible within the Render region."
  value       = render_postgres.indexer.connection_info.internal_connection_string
  sensitive   = true
}
