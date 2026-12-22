output "project_id" {
  description = "Railway project ID."
  value       = railway_project.indexer.id
}

output "indexer_service_id" {
  description = "Railway indexer service ID."
  value       = railway_service.indexer.id
}
