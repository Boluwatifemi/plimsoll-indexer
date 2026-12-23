package api

import (
	"net/http"
	"strings"
)

// route is one endpoint: where it is served and how it is documented.
//
// Registration and documentation live in the same table so the two cannot
// drift. Handler serves exactly these routes and the OpenAPI document is
// generated from exactly these routes (see GeneratedOpenAPI), so adding an
// endpoint without documenting it, or documenting one that is not served, is
// not possible.
type route struct {
	Method  string
	Pattern string
	// Doc is the operation's OpenAPI body in YAML: summary, operationId,
	// parameters, responses. It is indented under the path and method when the
	// document is generated.
	Doc    string
	Handle func(*Server, http.ResponseWriter, *http.Request)
	// Premium routes require X-Api-Key when API_KEY_AUTH_ENABLED is set.
	Premium bool
	// ServedBy names the registered route whose handler also answers this one.
	// Such an entry is documented but not registered itself.
	ServedBy string
}

// routes returns the API's endpoints in the order they are documented.
func routes() []route {
	routes := []route{
		{
			Method:  "GET",
			Pattern: "/livez",
			Handle:  (*Server).liveness,
			Doc: `
summary: Process liveness probe
description: >
  Confirms the HTTP process is running. It does not check dependencies, so a
  database outage does not cause an orchestrator to restart the process.
operationId: livenessProbe
responses:
  '200':
    description: Process is running
    content:
      application/json:
        schema:
          type: object
          properties:
            status:
              type: string
              example: "ok"
          required: [status]`,
		},
		{
			Method:  "GET",
			Pattern: "/readyz",
			Handle:  (*Server).readiness,
			Doc: `
summary: Service readiness probe
description: >
  Confirms the service can use its database. The check is bounded to 2 seconds.
operationId: readinessProbe
responses:
  '200':
    description: Service can accept requests
    content:
      application/json:
        schema:
          type: object
          properties:
            status:
              type: string
              example: "ok"
          required: [status]
  '503':
    description: Database is unavailable
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/healthz",
			Handle:  (*Server).health,
			Doc: `
summary: Health check and indexer sync status
operationId: healthCheck
responses:
  '200':
    description: Indexer is healthy and synced
    content:
      application/json:
        schema:
          type: object
          properties:
            status:
              type: string
              example: "ok"
            ingested_to_ledger:
              type: integer
              example: 42
            last_event_ledger:
              type: integer
              example: 40
            last_event_at:
              type: [string, "null"]
              format: date-time
              example: "2026-10-05T11:58:30Z"
            last_event_age_seconds:
              type: [integer, "null"]
              example: 90
          required:
            - status
            - ingested_to_ledger
            - last_event_ledger
            - last_event_at
            - last_event_age_seconds
  '503':
    description: Storage is unreachable or the ingest cursor cannot be read
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/healthz/db",
			Handle:  (*Server).connectionHealth,
			Doc: `
summary: Database connection health
description: >
  Runs a query on a pooled Postgres connection and reports how long it took,
  with the state of the pool. Independent of ingest progress, which /healthz
  covers. The check gives up after 2 seconds.
operationId: databaseHealthCheck
responses:
  '200':
    description: Postgres answered
    content:
      application/json:
        schema:
          type: object
          properties:
            status:
              type: string
              example: "ok"
            latency_ms:
              type: number
              description: Duration of the check, including any wait for a free connection.
              example: 0.412
            pool:
              $ref: '#/components/schemas/ConnectionPool'
          required: [status, latency_ms, pool]
  '503':
    description: >
      Postgres is unreachable or did not answer in time. details carries the
      same latency_ms and pool.
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '501':
    description: The configured store cannot check its connection
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/metrics",
			Handle:  (*Server).metrics,
			Doc: `
summary: Prometheus metrics
description: >
  Worker gauges such as RPC ledger drift, and with METRICS_ENABLED=true the
  ingest, poster, request and Go runtime metrics.
operationId: getMetrics
responses:
  '200':
    description: Prometheus text exposition format
    content:
      text/plain:
        schema:
          type: string
  '404':
    description: Metrics are not enabled
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/openapi.yaml",
			Handle:  (*Server).openAPI,
			Doc: `
summary: Get OpenAPI 3.1 specification
operationId: getOpenAPISpec
responses:
  '200':
    description: OpenAPI specification file
    content:
      application/yaml:
        schema:
          type: string`,
		},
		{
			Method:  "GET",
			Pattern: "/docs",
			Handle:  (*Server).docsUI,
			Doc: `
summary: Interactive API documentation
operationId: getDocs
responses:
  '200':
    description: Swagger UI for this document
    content:
      text/html:
        schema:
          type: string`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/network",
			Handle:  (*Server).network,
			Doc: `
summary: Discover network parameters and contract IDs
operationId: getNetworkInfo
responses:
  '200':
    description: Network discovery parameters
    headers:
      ETag:
        $ref: '#/components/headers/ETag'
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/NetworkInfo'
  '304':
    $ref: '#/components/responses/NotModified'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/version",
			Handle:  (*Server).version,
			Doc: `
summary: Report the running build's version, commit and Go version
operationId: getVersion
responses:
  '200':
    description: Build information for the running indexer
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/BuildInfo'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets",
			Handle:  (*Server).listAssets,
			Doc: `
summary: List all tracked assets with coverage and reports
operationId: listAssets
parameters:
  - name: min_tier
    in: query
    required: false
    description: Minimum tier level (1=transcribed, 2=issuer_signed, 3=auditor_signed)
    schema:
      type: integer
      enum: [1, 2, 3]
      default: 1
  - name: limit
    in: query
    required: false
    description: Maximum number of assets to return (1-200)
    schema:
      type: integer
      minimum: 1
      maximum: 200
      default: 50
  - name: cursor
    in: query
    required: false
    description: Opaque cursor returned as next_cursor by a previous page
    schema:
      type: string
responses:
  '200':
    description: List of tracked assets
    content:
      application/json:
        schema:
          type: object
          properties:
            assets:
              type: array
              items:
                $ref: '#/components/schemas/Asset'
            next_cursor:
              type: string
              description: Opaque cursor for the next page, present only when another page exists
          required:
            - assets
  '400':
    description: Invalid request parameter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/search",
			Handle:  (*Server).searchAssets,
			Doc: `
summary: Search listed assets by code or issuer
description: Case-insensitive substring match, at most 20 assets.
operationId: searchAssets
parameters:
  - name: q
    in: query
    required: true
    description: Part of an asset code or issuer address
    schema:
      type: string
      minLength: 1
  - $ref: '#/components/parameters/MinTier'
responses:
  '200':
    description: Matching assets
    content:
      application/json:
        schema:
          type: object
          properties:
            assets:
              type: array
              items:
                $ref: '#/components/schemas/Asset'
          required:
            - assets
  '400':
    $ref: '#/components/responses/InvalidRequest'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/covered",
			Handle:  (*Server).coveredAssets,
			Doc: `
summary: List only assets that are currently covered
description: >
  A shortcut for dashboards: the same Asset documents as /v1/assets,
  filtered with the contract's is_covered rule (fresh supply and report,
  coverage at least min_bps, report tier at least min_tier).
  is_covered has no defaults on chain, so this endpoint supplies its
  own: min_bps=10000 (100% backing) and max_age=24h.
operationId: listCoveredAssets
parameters:
  - name: min_tier
    in: query
    required: false
    description: Minimum tier level (1=transcribed, 2=issuer_signed, 3=auditor_signed)
    schema:
      type: integer
      enum: [1, 2, 3]
      default: 1
  - name: min_bps
    in: query
    required: false
    description: Minimum coverage in basis points (10000 = 100%)
    schema:
      type: integer
      minimum: 0
      maximum: 4294967295
      default: 10000
  - name: max_age
    in: query
    required: false
    description: Maximum age of the supply snapshot and report, as a Go duration
    schema:
      type: string
      example: "24h"
      default: "24h"
  - name: limit
    in: query
    required: false
    description: Maximum number of assets to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
  - name: offset
    in: query
    required: false
    description: Number of matching assets to skip
    schema:
      type: integer
      minimum: 0
      default: 0
responses:
  '200':
    description: Covered assets
    content:
      application/json:
        schema:
          type: object
          properties:
            assets:
              type: array
              items:
                $ref: '#/components/schemas/Asset'
            next_offset:
              type: integer
              description: Present when another page exists; pass it as offset.
          required:
            - assets
  '400':
    description: Invalid query parameter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/assets/batch",
			Handle:  (*Server).batchAssets,
			Premium: true,
			Doc: `
summary: Get several assets in one request
description: >
  Returns the same document as GET /v1/assets/{sac} for each listed address, in
  request order. Addresses that are not listed are returned in not_listed
  instead of failing the request, and repeated addresses are answered once.
operationId: batchGetAssets
security:
  - ApiKeyAuth: []
parameters:
  - name: min_tier
    in: query
    required: false
    description: Minimum tier level (1=transcribed, 2=issuer_signed, 3=auditor_signed)
    schema:
      type: integer
      enum: [1, 2, 3]
      default: 1
requestBody:
  required: true
  content:
    application/json:
      schema:
        type: array
        minItems: 1
        maxItems: 50
        items:
          type: string
          pattern: '^C[A-Z2-7]{55}$'
responses:
  '200':
    description: The listed assets, and the addresses that are not listed
    content:
      application/json:
        schema:
          type: object
          properties:
            assets:
              type: array
              items:
                $ref: '#/components/schemas/Asset'
            not_listed:
              type: array
              items:
                type: string
          required: [assets, not_listed]
  '400':
    description: Invalid min_tier, or an empty, oversized or invalid request body
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/assets/batch-covered",
			Handle:  (*Server).batchCoverage,
			Premium: true,
			Doc: `
summary: Get coverage status for multiple assets
operationId: batchAssetCoverage
security:
  - ApiKeyAuth: []
requestBody:
  required: true
  content:
    application/json:
      schema:
        type: array
        minItems: 1
        maxItems: 50
        items:
          type: string
          pattern: '^C[A-Z2-7]{55}$'
responses:
  '200':
    description: Coverage status for each requested asset, in request order
    content:
      application/json:
        schema:
          type: object
          properties:
            assets:
              type: array
              items:
                type: object
                properties:
                  sac:
                    type: string
                  coverage:
                    oneOf:
                      - $ref: '#/components/schemas/Coverage'
                      - type: "null"
                required: [sac, coverage]
          required: [assets]
  '400':
    description: Empty, oversized, or invalid request body
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}",
			Handle:  (*Server).getAsset,
			Doc: `
summary: Get details, latest supply, reports, and coverage for a specific asset
operationId: getAsset
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: min_tier
    in: query
    required: false
    description: Minimum tier level (1=transcribed, 2=issuer_signed, 3=auditor_signed)
    schema:
      type: integer
      enum: [1, 2, 3]
      default: 1
responses:
  '200':
    description: Asset details and current status
    headers:
      ETag:
        $ref: '#/components/headers/ETag'
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/Asset'
  '304':
    $ref: '#/components/responses/NotModified'
  '400':
    description: Invalid request parameter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:   "HEAD",
			Pattern:  "/v1/assets/{sac}",
			Handle:   (*Server).headAsset,
			ServedBy: "GET /v1/assets/{sac}",
			Doc: `
summary: Check whether an asset is listed
operationId: headAsset
description: >-
  Returns 200 when the asset is listed and 404 when it is not, so clients
  can check existence without downloading the full asset document. The
  response never has a body.
parameters:
  - $ref: '#/components/parameters/SAC'
responses:
  '200':
    description: Asset is listed. No response body.
  '400':
    description: sac is not a contract strkey. No response body.
  '404':
    description: Asset is not listed. No response body.`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/supply",
			Handle:  (*Server).supplyHistory,
			Doc: `
summary: Get historical supply snapshots for an asset
operationId: getSupplyHistory
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: limit
    in: query
    required: false
    description: Maximum number of snapshots to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
responses:
  '200':
    description: Supply history snapshots
    headers:
      X-Total-Count:
        description: Total number of matching supply snapshots, before applying limit.
        schema:
          type: integer
          format: int64
          minimum: 0
    content:
      application/json:
        schema:
          type: object
          properties:
            supply:
              type: array
              items:
                $ref: '#/components/schemas/Supply'
          required:
            - supply
  '400':
    description: Invalid limit parameter, or sac is not a contract strkey
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/reports",
			Handle:  (*Server).reportHistory,
			Doc: `
summary: Get historical reserve reports for an asset
operationId: getReportHistory
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: limit
    in: query
    required: false
    description: Maximum number of reports to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
responses:
  '200':
    description: Reserve report history
    headers:
      X-Total-Count:
        description: Total number of matching reserve reports, before applying limit.
        schema:
          type: integer
          format: int64
          minimum: 0
    content:
      application/json:
        schema:
          type: object
          properties:
            reports:
              type: array
              items:
                $ref: '#/components/schemas/Report'
          required:
            - reports
  '400':
    description: Invalid limit parameter, or sac is not a contract strkey
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/tier-history",
			Handle:  (*Server).tierHistory,
			Doc: `
summary: Coverage tier changes over time for an asset
description: >-
  Reports each instant the effective coverage tier changed, oldest first.
  The tier at an instant is the tier of the best report posted at or before
  it, using the same latest-per-tier and as_of rules as coverage(); only a
  change of tier creates an entry, so a newer report at the same tier does
  not.
operationId: getAssetTierHistory
parameters:
  - $ref: '#/components/parameters/SAC'
  - $ref: '#/components/parameters/MinTier'
responses:
  '200':
    description: Coverage tier transitions, oldest first
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/TierHistory'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/reports/export.csv",
			Handle:  (*Server).reportExport,
			Premium: true,
			Doc: `
summary: Export complete reserve report history for an asset
operationId: exportReportHistory
security:
  - ApiKeyAuth: []
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: from
    in: query
    required: false
    description: Include reports posted on or after this UTC date
    schema:
      type: string
      format: date
  - name: to
    in: query
    required: false
    description: Include reports posted through this UTC date
    schema:
      type: string
      format: date
responses:
  '200':
    description: CSV report history, paginated internally
    headers:
      Content-Disposition:
        description: Indicates that the CSV is an attachment
        schema:
          type: string
    content:
      text/csv:
        schema:
          type: string
          example: |-
            ledger,timestamp,reporter,bps,tier,doc_uri
            42,2026-10-05T12:00:00Z,G...,10200,issuer_signed,https://example.test/report
  '400':
    description: Invalid date parameter, or sac is not a contract strkey
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/covered",
			Handle:  (*Server).covered,
			Doc: `
summary: Answer is_covered for one asset, with the reason
description: >
  Applies the contract's is_covered rule to the indexed figures. reason is one
  of no_supply, no_report, stale_supply, stale_report, under_backed or covered.
operationId: getAssetCovered
parameters:
  - $ref: '#/components/parameters/SAC'
  - $ref: '#/components/parameters/MinTier'
  - name: min_bps
    in: query
    required: false
    description: Minimum coverage in basis points
    schema:
      type: integer
      minimum: 0
      default: 10000
  - name: max_age
    in: query
    required: false
    description: Maximum age of the supply snapshot and the report, as a Go duration
    schema:
      type: string
      default: 24h
responses:
  '200':
    description: The verdict and its reason
    content:
      application/json:
        schema:
          type: object
          properties:
            covered:
              type: boolean
            reason:
              type: string
              enum: [no_supply, no_report, stale_supply, stale_report, under_backed, covered]
          required: [covered, reason]
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/coverage",
			Handle:  (*Server).coverageSeries,
			Doc: `
summary: Get a time series of coverage at a minimum tier
description: >-
  Each point uses the latest supply snapshot and the best report posted
  at or before its instant, chosen with the same tier and basis-point
  rules as coverage() on-chain. A point's coverage is null when no supply
  snapshot or no qualifying report was known then.
operationId: getCoverageSeries
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: from
    in: query
    required: false
    description: Start of the series as an RFC 3339 timestamp (defaults to 24 hours before to)
    schema:
      type: string
      format: date-time
      example: "2026-11-24T12:00:00Z"
  - name: to
    in: query
    required: false
    description: End of the series as an RFC 3339 timestamp (defaults to now)
    schema:
      type: string
      format: date-time
      example: "2026-11-25T12:00:00Z"
  - name: interval
    in: query
    required: false
    description: Distance between points, from 5m to 7d; at most 1000 points per request
    schema:
      type: string
      pattern: '^[0-9]+(m|h|d)$'
      default: 1h
      example: "1h"
  - name: min_tier
    in: query
    required: false
    description: Minimum tier level (1=transcribed, 2=issuer_signed, 3=auditor_signed)
    schema:
      type: integer
      enum: [1, 2, 3]
      default: 1
responses:
  '200':
    description: Coverage time series, oldest point first
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/CoverageSeries'
  '400':
    description: Invalid sac, min_tier, timestamp, interval, or more than 1000 points
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/coverage/now",
			Handle:  (*Server).coverageNow,
			Doc: `
summary: Get the current coverage figure without the asset document
operationId: getCoverageNow
description: >-
  Returns the bps, tier, as_of and reporter of the live reserve report the
  coverage-ledger contract selects: the newest report per tier, ties going
  to the stronger tier, with bps rounded by the contract's own rule. It is
  the same figure as coverage on /v1/assets/{sac}, without the supply,
  reports and history payload.
parameters:
  - $ref: '#/components/parameters/SAC'
responses:
  '200':
    description: Current coverage figure
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/CoverageNow'
  '400':
    description: sac is not a contract strkey
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Asset is not listed, or no live report exists to measure coverage
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/disputes",
			Handle:  (*Server).disputes,
			Doc: `
summary: List disputes across all assets
description: >
  Returns disputes opened against any asset's reserve reports, newest first.
  Filters combine: a dispute is returned when it matches all of them. A filter
  that matches nothing returns an empty list.
operationId: listDisputes
parameters:
  - name: status
    in: query
    required: false
    description: Restrict to open or resolved disputes; omit for both
    schema:
      type: string
      enum: [open, resolved]
  - name: sac
    in: query
    required: false
    description: Restrict to one asset, by its Stellar Asset Contract address
    schema:
      type: string
  - name: reporter
    in: query
    required: false
    description: Restrict to disputes of reports signed by this address
    schema:
      type: string
  - name: disputer
    in: query
    required: false
    description: Restrict to disputes opened by this watcher
    schema:
      type: string
  - name: limit
    in: query
    required: false
    description: Maximum number of disputes to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
  - name: offset
    in: query
    required: false
    description: Number of disputes to skip
    schema:
      type: integer
      minimum: 0
      default: 0
responses:
  '200':
    description: Matching disputes
    content:
      application/json:
        schema:
          type: object
          properties:
            disputes:
              type: array
              items:
                allOf:
                  - type: object
                    properties:
                      sac:
                        type: string
                        description: Stellar Asset Contract address of the disputed asset.
                    required: [sac]
                  - $ref: '#/components/schemas/Dispute'
            next_offset:
              type: integer
              description: Present when another page exists; pass it as offset.
          required:
            - disputes
  '400':
    description: Invalid status, sac, reporter, disputer, limit or offset
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/disputes",
			Handle:  (*Server).disputeHistory,
			Doc: `
summary: List disputes for an asset
description: >
  Returns disputes opened against the asset's reserve reports, newest
  first. A dispute is keyed by the report's as_of timestamp and records
  the reporter who signed the report and the watcher who challenged it.
  The current contracts do not emit dispute events yet
  (plimsoll-contracts#91); until a deployment does, the list is empty.
operationId: listAssetDisputes
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: status
    in: query
    required: false
    description: Restrict to open or resolved disputes; omit for both
    schema:
      type: string
      enum: [open, resolved]
  - name: limit
    in: query
    required: false
    description: Maximum number of disputes to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
  - name: offset
    in: query
    required: false
    description: Number of disputes to skip
    schema:
      type: integer
      minimum: 0
      default: 0
responses:
  '200':
    description: Disputes for the asset
    content:
      application/json:
        schema:
          type: object
          properties:
            disputes:
              type: array
              items:
                $ref: '#/components/schemas/Dispute'
            next_offset:
              type: integer
              description: Present when another page exists; pass it as offset.
          required:
            - disputes
  '400':
    description: Invalid status, limit, offset, or sac
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/tier-breakdown",
			Handle:  (*Server).tierBreakdown,
			Premium: true,
			Doc: `
summary: Get each reporter's contribution to each tier of an asset's reserve evidence
description: >
  For every reporter that has posted a reserve report for the asset, how many
  reports they posted at each tier, their latest at each, whether it is that
  tier's latest report, and whether it is the report coverage is computed from
  at min_tier (the contract's rule: the latest report among tiers at or above
  min_tier, ties to the stronger tier). All three tiers are listed, strongest
  first, so an empty tier shows. Reporters are ordered by report count, then
  address; revoked reporters are included with registered false. diversity is
  the asset's concentration metric, recomputed with every report.
operationId: getTierBreakdown
security:
  - ApiKeyAuth: []
parameters:
  - $ref: '#/components/parameters/SAC'
  - $ref: '#/components/parameters/MinTier'
responses:
  '200':
    description: Per-reporter tier contribution
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/TierBreakdown'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/reporters/diversity",
			Handle:  (*Server).reporterDiversity,
			Doc: `
summary: Get reporter concentration metrics for an asset
description: >
  Returns how concentrated the asset's reserve evidence is: the distinct
  reporters and tiers behind its reports, the Herfindahl-Hirschman index of
  report counts in basis points (10000 for a single reporter, 10000/n for n
  equal reporters), the top reporter and their share, and when the figures
  were computed. An asset with no reports returns zero counts and figures.
operationId: getReporterDiversity
parameters:
  - $ref: '#/components/parameters/SAC'
responses:
  '200':
    description: Reporter concentration metrics
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ReporterDiversity'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/credibility-weights",
			Handle:  (*Server).credibilityWeights,
			Premium: true,
			Doc: `
summary: Get each reporter's share of the stake behind an asset's reports
description: >
  Lists the reporters who have posted a reserve report for the asset at
  min_tier or stronger and are still registered, with the stake the reporter
  registry tracks for them and their share of the total, largest first. A
  reporter whose stake is not known is listed with null stake and weight_bps and
  left out of total_stake. Informational: the contract's coverage figure is not
  weighted by stake.
operationId: getCredibilityWeights
security:
  - ApiKeyAuth: []
parameters:
  - $ref: '#/components/parameters/SAC'
  - $ref: '#/components/parameters/MinTier'
responses:
  '200':
    description: Stake-weighted share per reporter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/CredibilityWeights'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/bond",
			Handle:  (*Server).assetBond,
			Doc: `
summary: Get known reporter bonds behind an asset's reserve reports
description: >
  Lists indexed reporter stakes for reporters who have posted on this asset at
  min_tier or stronger. Bond values are in stroops. total_known_bond_stroops
  excludes reporters whose stake is unknown; their count is reported separately.
  This is tracked stake, not a per-asset minimum requirement: the reporter
  registry's minimum stake setting is global.
operationId: getAssetBond
parameters:
  - $ref: '#/components/parameters/SAC'
  - $ref: '#/components/parameters/MinTier'
responses:
  '200':
    description: Known reporter bonds associated with the asset
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/AssetBond'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/vault",
			Handle:  (*Server).getAssetVault,
			Premium: true,
			Doc: `
summary: Get indexed vault metadata for an asset
operationId: getAssetVault
security:
  - ApiKeyAuth: []
parameters:
  - $ref: '#/components/parameters/SAC'
responses:
  '200':
    description: Vault metadata for the asset
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/Vault'
  '400':
    description: sac is not a contract strkey
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'
  '404':
    description: No vault indexed for the asset
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/audit",
			Handle:  (*Server).auditHistory,
			Premium: true,
			Doc: `
summary: Get the coverage audit trail for an asset
operationId: getAssetAudit
security:
  - ApiKeyAuth: []
description: >-
  Returns indexed asset listing, supply-posted, and report-posted events
  ordered by ledger and event ID ascending. Retractions, disputes,
  threshold changes, and alias changes are not currently indexed.
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: limit
    in: query
    required: false
    description: Maximum number of events to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
  - name: cursor
    in: query
    required: false
    description: Opaque cursor returned by the previous page
    schema:
      type: string
responses:
  '200':
    description: Audit events in ascending ledger order
    content:
      application/json:
        schema:
          type: object
          properties:
            events:
              type: array
              items:
                $ref: '#/components/schemas/AuditEvent'
            next_cursor:
              type: string
          required:
            - events
  '400':
    description: Invalid cursor, limit, or SAC
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'
  '404':
    description: Asset not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/issuers",
			Handle:  (*Server).listIssuers,
			Doc: `
summary: List indexed issuers with their assets and coverage status
operationId: listIssuers
description: >-
  Issuers are derived from the listed assets. They are ordered by asset
  count, most first, and ties are broken by issuer address. An issuer is
  covered only when every one of its assets has a live coverage figure
  and all of them are at 100% or more.
parameters:
  - name: covered
    in: query
    required: false
    description: Keep only issuers that are covered (true) or only those that are not (false)
    schema:
      type: boolean
  - name: limit
    in: query
    required: false
    description: Maximum number of issuers to return (1-200)
    schema:
      type: integer
      minimum: 1
      maximum: 200
      default: 50
  - name: cursor
    in: query
    required: false
    description: Opaque cursor returned as next_cursor by a previous page
    schema:
      type: string
responses:
  '200':
    description: List of indexed issuers
    content:
      application/json:
        schema:
          type: object
          properties:
            issuers:
              type: array
              items:
                $ref: '#/components/schemas/Issuer'
            next_cursor:
              type: string
              description: Opaque cursor for the next page, present only when another page exists
          required:
            - issuers
  '400':
    description: Invalid request parameter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/issuers/{issuer}/toml",
			Handle:  (*Server).getIssuerToml,
			Doc: `
summary: Get the latest cached stellar.toml snapshot for an issuer
operationId: getIssuerToml
parameters:
  - name: issuer
    in: path
    required: true
    description: Stellar issuer account public key
    schema:
      type: string
      pattern: '^G[A-Z2-7]{55}$'
      example: "GBIE3ANCRVCBWETUZXWYKRMP27LQVJHX757XXAQUT3LYHVTNFPPPXEY4"
responses:
  '200':
    description: Latest cached stellar.toml snapshot
    headers:
      Last-Modified:
        description: HTTP-date timestamp when the snapshot was most recently fetched
        schema:
          type: string
          example: "Tue, 24 Nov 2026 15:00:00 GMT"
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/IssuerTomlSnapshot'
  '400':
    description: issuer is not a Stellar account public key
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Issuer has not been synced yet
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/reporters",
			Handle:  (*Server).reporters,
			Doc: `
summary: List registered reporters, their strongest report tier and counts
operationId: listReporters
description: >
  Returns the registry's active reporters. Revoked reporters are soft-deleted
  and returned only with include_deleted=true or active=false. tier is the strongest reserve-report tier
  the reporter has posted (null when they have never posted one), and
  asset_count and report_count are derived from the reserve reports
  they signed. reputation_score and expires_at are registry fields
  that current contract deployments do not expose, so they are null until
  a registry version provides them (plimsoll-contracts#72 and #92).
parameters:
  - name: tier
    in: query
    required: false
    description: Only reporters whose strongest report is at this tier
    schema:
      type: string
      enum: ['1', '2', '3', transcribed, issuer_signed, auditor_signed]
  - name: active
    in: query
    required: false
    description: >
      true for active reporters only, false for revoked ones only.
    schema:
      type: boolean
  - name: include_deleted
    in: query
    required: false
    description: Include reporters the registry de-registered, which are soft-deleted rather than removed
    schema:
      type: boolean
      default: false
  - name: sort
    in: query
    required: false
    description: Sort column; missing scores and expiries sort last
    schema:
      type: string
      enum: [name, address, tier, score, expiry, updated_at]
      default: name
  - name: order
    in: query
    required: false
    schema:
      type: string
      enum: [asc, desc]
      default: asc
  - name: limit
    in: query
    required: false
    description: Maximum number of reporters to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
  - name: offset
    in: query
    required: false
    description: Number of reporters to skip
    schema:
      type: integer
      minimum: 0
      default: 0
responses:
  '200':
    description: List of registered reporters
    content:
      application/json:
        schema:
          type: object
          properties:
            reporters:
              type: array
              items:
                $ref: '#/components/schemas/Reporter'
            next_offset:
              type: integer
              description: Present when another page exists; pass it as offset.
          required:
            - reporters
  '400':
    description: Invalid query parameter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/changelog",
			Handle:  (*Server).changelog,
			Doc: `
summary: List breaking changes per released API version
operationId: getChangelog
description: >-
  Machine-readable changelog, newest version first, generated from the
  hand-maintained CHANGELOG.yaml. Each version lists the changes that
  break existing clients: removed fields, renamed endpoints and new
  required parameters.
responses:
  '200':
    description: Breaking changes per version, newest first
    content:
      application/json:
        schema:
          type: object
          properties:
            changelog:
              type: array
              items:
                $ref: '#/components/schemas/ChangelogEntry'
          required:
            - changelog`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/stats",
			Handle:  (*Server).stats,
			Premium: true,
			Doc: `
summary: Global protocol statistics (total assets, reporters, reports)
operationId: getStats
responses:
  '200':
    description: Global protocol statistics
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/Stats'
  '500':
    description: Statistics could not be read
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/reporters/banned",
			Handle:  (*Server).bannedReporters,
			Doc: `
summary: List permanently banned reporter addresses
description: Newest ban first. X-Total-Count is the number of banned addresses.
operationId: listBannedReporters
parameters:
  - $ref: '#/components/parameters/Limit'
  - $ref: '#/components/parameters/Offset'
responses:
  '200':
    description: One page of banned reporters
    headers:
      X-Total-Count:
        description: Number of banned addresses
        schema:
          type: integer
    content:
      application/json:
        schema:
          type: object
          properties:
            banned_reporters:
              type: array
              items:
                $ref: '#/components/schemas/BannedReporter'
            next_offset:
              type: integer
              description: Offset of the next page; absent on the last page
          required:
            - banned_reporters
  '400':
    $ref: '#/components/responses/InvalidRequest'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/reporters/{address}/delegation",
			Handle:  (*Server).reporterDelegation,
			Doc: `
summary: Delegation relationships of a reporter address
description: >-
  The delegate the address appointed to post on its behalf, the reporters that
  currently delegate to it, and its appointment history newest first.
operationId: getReporterDelegation
parameters:
  - name: address
    in: path
    required: true
    description: Stellar account (G...) or contract (C...) address
    schema:
      type: string
      pattern: '^[GC][A-Z2-7]{55}$'
  - $ref: '#/components/parameters/Limit'
responses:
  '200':
    description: Delegation relationships; empty for an address with none
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ReporterDelegation'
  '400':
    $ref: '#/components/responses/InvalidRequest'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/admin/materialized-views",
			Handle:  (*Server).listMaterializedViews,
			Doc: `
summary: List materialized views and their last manual rebuild
operationId: listMaterializedViews
security:
  - WebhookAdminAuth: []
responses:
  '200':
    description: Materialized views in the indexer schema
    content:
      application/json:
        schema:
          type: object
          properties:
            materialized_views:
              type: array
              items:
                $ref: '#/components/schemas/MaterializedView'
          required:
            - materialized_views
  '401':
    $ref: '#/components/responses/Unauthorized'
  '503':
    $ref: '#/components/responses/OpsNotConfigured'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/admin/materialized-views/{name}/refresh",
			Handle:  (*Server).refreshMaterializedView,
			Doc: `
summary: Rebuild a materialized view now
description: >-
  For operators who changed the rows a view summarises outside ingestion.
  With concurrently=true the view stays readable during the rebuild; this
  needs a unique index on the view.
operationId: refreshMaterializedView
security:
  - WebhookAdminAuth: []
parameters:
  - name: name
    in: path
    required: true
    schema:
      type: string
      example: latest_coverage
  - name: concurrently
    in: query
    required: false
    schema:
      type: boolean
      default: false
responses:
  '200':
    description: The view was rebuilt
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ViewRefresh'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '401':
    $ref: '#/components/responses/Unauthorized'
  '404':
    description: No materialized view with that name
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '409':
    description: A rebuild of this view is already running
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    $ref: '#/components/responses/OpsNotConfigured'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/proof",
			Handle:  (*Server).reserveProof,
			Doc: `
summary: Get the latest merkle reserve proof hash of an asset
description: >
  The merkle root of reserve evidence attached to the asset's most recent
  report, by as_of, that carries one, with the report it belongs to. A newer
  report without a proof does not hide it, so compare as_of before relying on
  it. The hash is served as the reporter posted it; the indexer does not verify
  the evidence behind it.
operationId: getReserveProof
parameters:
  - $ref: '#/components/parameters/SAC'
  - $ref: '#/components/parameters/MinTier'
responses:
  '200':
    description: Latest proof hash
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ReserveProof'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    description: The asset is not listed (asset_not_listed), or no report at this tier carries a proof (proof_not_found)
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/reporters/{address}/reports/latest",
			Handle:  (*Server).latestReporterReport,
			Doc: `
summary: Get most recent report by reporter
operationId: latestReporterReport
parameters:
  - $ref: '#/components/parameters/ReporterAddress'
responses:
  '200':
    description: Most recent reserve report by the reporter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/Report'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    description: Reporter not found or no reports
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/reports/count",
			Handle:  (*Server).assetReportCount,
			Doc: `
summary: Get report count without full list
operationId: assetReportCount
parameters:
  - $ref: '#/components/parameters/SAC'
responses:
  '200':
    description: Total report count for the asset
    content:
      application/json:
        schema:
          type: object
          properties:
            count:
              type: integer
              format: int64
              minimum: 0
          required: [count]
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/supply/history",
			Handle:  (*Server).assetSupplyHistory,
			Doc: `
summary: Get historical circulating supply data
operationId: assetSupplyHistory
parameters:
  - $ref: '#/components/parameters/SAC'
responses:
  '200':
    description: Historical supply data
    content:
      application/json:
        schema:
          type: array
          items:
            $ref: '#/components/schemas/Supply'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/reporters/{address}/stake-lock",
			Handle:  (*Server).stakeLock,
			Doc: `
summary: Get whether open disputes hold a reporter's stake, and until when
description: >
  A reporter's stake is locked while a watcher's dispute on one of their
  reports is open and its hold has not ended. unlock_ledger is the first ledger
  at which no current dispute holds it; it comes sooner if the disputes are
  resolved. Derived from the coverage ledger's dispute events as indexed up to
  as_of_ledger.
operationId: getReporterStakeLock
parameters:
  - $ref: '#/components/parameters/ReporterAddress'
responses:
  '200':
    description: Stake lock status
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/StakeLock'
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    description: No reporter with this address is indexed
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/reporters/{address}/contributions",
			Handle:  (*Server).reporterContributions,
			Doc: `
summary: Get per-asset coverage share list for a reporter
operationId: reporterContributions
description: >
  Lists every asset where this reporter has posted a reserve report, along with
  their per-asset coverage share (bps) and tier. This is useful for
  credentialing/whitelisting a reporter's coverage across the protocol.
parameters:
  - $ref: '#/components/parameters/ReporterAddress'
  - name: min_tier
    in: query
    required: false
    description: Minimum tier level to include (1=transcribed, 2=issuer_signed, 3=auditor_signed)
    schema:
      type: integer
      enum: [1, 2, 3]
      default: 1
  - name: min_bps
    in: query
    required: false
    description: Minimum coverage in basis points to include
    schema:
      type: integer
      minimum: 0
      maximum: 4294967295
      default: 0
  - name: limit
    in: query
    required: false
    description: Maximum number of assets to return (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
  - name: offset
    in: query
    required: false
    description: Number of assets to skip
    schema:
      type: integer
      minimum: 0
      default: 0
responses:
  '200':
    description: Per-asset coverage share list for the reporter
    content:
      application/json:
        schema:
          type: object
          properties:
            contributions:
              type: array
              items:
                type: object
                properties:
                  sac:
                    type: string
                    description: Asset contract address
                  code:
                    type: string
                    description: Asset code
                  issuer:
                    type: string
                    description: Asset issuer address
                  tier:
                    type: integer
                    description: Report tier (1=transcribed, 2=issuer_signed, 3=auditor_signed)
                  bps:
                    type: integer
                    description: Coverage in basis points (null when nothing is owed)
                  as_of:
                    type: string
                    format: date-time
                    description: Report as_of timestamp
                  reporter:
                    type: string
                    description: Reporter address
                  doc_uri:
                    type: string
                    description: Report document URI
                required: [sac, tier, bps, as_of, reporter]
            total_assets:
              type: integer
              description: Total number of assets the reporter has reports for
          required: [contributions]
  '400':
    description: Invalid request parameter
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/breakdowns/{hash}",
			Handle:  (*Server).breakdown,
			Doc: `
summary: Get raw supply breakdown by hash
operationId: getBreakdown
parameters:
  - name: hash
    in: path
    required: true
    description: SHA-256 breakdown hash, 64 hex characters
    schema:
      type: string
      pattern: '^[0-9a-fA-F]{64}$'
responses:
  '200':
    description: Raw JSON breakdown served verbatim
    headers:
      ETag:
        $ref: '#/components/headers/ETag'
    content:
      application/json:
        schema:
          type: object
  '304':
    $ref: '#/components/responses/NotModified'
  '400':
    description: Hash is not 64 hex characters
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Breakdown hash not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/governance/votes",
			Handle:  (*Server).governanceVotes,
			Doc: `
summary: List active on-chain governance votes
description: >
  Active upgrade proposals on Plimsoll contracts. Pending contract upgrades are
  the governance actions the contracts expose today. Each vote is derived from
  upgrade_proposed events and is active until upgrade_executed,
  upgrade_cancelled or a later proposal supersedes it. ready and
  ledgers_remaining are measured against latest_ledger.
operationId: listGovernanceVotes
parameters:
  - $ref: '#/components/parameters/Limit'
responses:
  '200':
    description: Active governance votes
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/GovernanceVotes'
  '400':
    $ref: '#/components/responses/InvalidRequest'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/admin/time-locked-actions",
			Handle:  (*Server).timeLockedActions,
			Doc: `
summary: List time-locked admin actions on the Plimsoll contracts
description: >
  Admin actions that cannot run until a ledger delay has passed. Today these are
  contract upgrades on the coverage ledger and the reporter registry: the admin
  proposes a wasm hash with propose_upgrade, and execute_upgrade can install it
  from executable_at_ledger on. A new proposal replaces the pending one
  (superseded) and restarts the clock. Pending actions by default, soonest
  executable first. ready and ledgers_remaining are against latest_ledger, the
  latest ledger the indexer has scanned, and are null for a resolved action.
  Read-only and unauthenticated: every field comes from public contract events.
operationId: listTimeLockedActions
parameters:
  - name: status
    in: query
    description: Which actions to list.
    schema:
      type: string
      enum: [pending, executed, cancelled, superseded, all]
      default: pending
  - name: contract
    in: query
    description: Only actions on this contract.
    schema:
      type: string
      pattern: '^C[A-Z2-7]{55}$'
  - $ref: '#/components/parameters/Limit'
responses:
  '200':
    description: Time-locked actions
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/TimeLockedActions'
  '400':
    $ref: '#/components/responses/InvalidRequest'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/admin/reporter/{address}/suspend",
			Handle:  (*Server).suspendReporter,
			Doc: `
summary: Temporarily suspend a reporter in the indexer API
description: >
  Requires Authorization: Bearer <WEBHOOK_ADMIN_TOKEN>. The suspension is
  local administrative metadata and does not revoke the reporter on chain or
  change contract-derived coverage. It expires automatically at suspended_until.
operationId: suspendReporter
security:
  - WebhookAdminAuth: []
parameters:
  - name: address
    in: path
    required: true
    schema:
      type: string
      pattern: '^G[A-Z2-7]{55}$'
requestBody:
  required: true
  content:
    application/json:
      schema:
        type: object
        properties:
          suspended_until:
            type: string
            format: date-time
            description: Future RFC3339 timestamp when the local suspension expires.
        required: [suspended_until]
responses:
  '200':
    description: Reporter suspension recorded
    content:
      application/json:
        schema:
          type: object
          properties:
            address:
              type: string
            status:
              type: string
              enum: [suspended]
            suspended_until:
              type: string
              format: date-time
          required: [address, status, suspended_until]
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '401':
    description: Missing or invalid admin token
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: No active reporter at this address
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    description: Reporter suspension is not configured
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/contracts/{contract}/versions",
			Handle:  (*Server).contractVersions,
			Doc: `
summary: List the code a Plimsoll contract has run
description: >
  The contract's code history as the indexer has seen it, oldest first: one
  epoch per upgrade_executed event, and the live code read from the contract
  instance. An epoch covers every event with an id after starts_after, up to
  the next epoch. version is the contract's own version() for that code, null
  when the contract does not export one or the code was replaced before the
  indexer could read it. Every stored event carries the wasm hash and version
  of its epoch, or null when it predates every epoch the indexer knows, so a
  decoder can tell which code wrote an event before relying on its meaning.
operationId: getContractVersions
parameters:
  - name: contract
    in: path
    required: true
    description: Contract address
    schema:
      type: string
      pattern: '^C[A-Z2-7]{55}$'
responses:
  '200':
    description: Code epochs, oldest first
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ContractVersions'
  '400':
    $ref: '#/components/responses/InvalidRequest'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/events",
			Handle:  (*Server).events,
			Premium: true,
			Doc: `
summary: Stream ingested contract events as server-sent events
operationId: streamEvents
security:
  - ApiKeyAuth: []
description: |
  Emits asset_listed, supply_posted and reserve_posted frames as
  they commit during ingestion, so a client does not have to poll. Each
  frame's data is the same JSON the corresponding REST resource serves.
  Send the id of the last frame received as Last-Event-ID when
  reconnecting to replay missed events from storage. : keepalive
  comments are sent on idle connections.
parameters:
  - name: Last-Event-ID
    in: header
    required: false
    description: Event id to resume after; the last id the client received.
    schema:
      type: string
      example: "0023421401557905408-0000000000"
responses:
  '200':
    description: >-
      Server-sent event stream. Frames carry an id, an event name
      (asset_listed, supply_posted or reserve_posted) and a single
      JSON data line.
    content:
      text/event-stream:
        schema:
          type: string
  '401':
    $ref: '#/components/responses/APIKeyUnauthorized'
  '503':
    description: Streaming is not configured, or the subscriber cap is reached
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/assets/{sac}/stream",
			Handle:  (*Server).assetEvents,
			Doc: `
summary: Stream ingested contract events for an asset
operationId: streamAssetEvents
description: |
  Emits asset_listed, supply_posted and reserve_posted frames for this asset
  as they commit during ingestion. Frames use the same event payloads as
  GET /v1/events and support Last-Event-ID replay.
parameters:
  - $ref: '#/components/parameters/SAC'
  - name: Last-Event-ID
    in: header
    required: false
    description: Event id to resume after; the last id the client received.
    schema:
      type: string
responses:
  '200':
    description: Server-sent event stream containing this asset's events
    content:
      text/event-stream:
        schema:
          type: string
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '404':
    $ref: '#/components/responses/AssetNotFound'
  '503':
    description: Streaming is not configured, or the subscriber cap is reached
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/webhooks",
			Handle:  (*Server).createWebhook,
			Doc: `
summary: Register an issuer TOML change webhook endpoint
operationId: createWebhook
description: >-
  Registers one HTTPS endpoint for the authenticated API key. A key may
  register up to 10 endpoints; every event is delivered to all of them.
  The signing secret is shown only in this response. Endpoints created
  before endpoints were keyed remain visible to every key.
security:
  - WebhookAdminAuth: []
  - WebhookOwnerAuth: []
requestBody:
  required: true
  content:
    application/json:
      schema:
        type: object
        properties:
          url:
            type: string
            format: uri
            example: "https://example.com/plimsoll-hook"
        required: [url]
responses:
  '201':
    description: Webhook created; secret is shown only in this response
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/CreatedWebhook'
  '400':
    description: Invalid URL or request body
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    description: Missing or invalid API key
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '422':
    description: The key already has 10 registered endpoints
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    description: Webhook management is not configured
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/webhooks",
			Handle:  (*Server).listWebhooks,
			Doc: `
summary: List the authenticated key's webhooks and their delivery state
operationId: listWebhooks
security:
  - WebhookAdminAuth: []
responses:
  '200':
    description: Registered webhook destinations
    content:
      application/json:
        schema:
          type: object
          properties:
            webhooks:
              type: array
              items:
                $ref: '#/components/schemas/Webhook'
          required: [webhooks]
  '401':
    description: Missing or invalid administrator token
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    description: Webhook management is not configured
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "GET",
			Pattern: "/v1/webhooks/{id}/dlq",
			Handle:  (*Server).listWebhookDLQ,
			Doc: `
summary: List failed webhook deliveries (dead letters)
description: |
  deliveries are the payloads that exhausted their retries, newest first;
  their ids are what the retry endpoint takes. failed_attempts is the log of
  every failed request, with the latency measured from sending the request to
  receiving the complete response.
operationId: listWebhookDLQ
security:
  - WebhookAdminAuth: []
parameters:
  - name: id
    in: path
    required: true
    schema:
      type: integer
      minimum: 1
  - name: limit
    in: query
    required: false
    description: Maximum number of rows to return in each list (1-1000)
    schema:
      type: integer
      minimum: 1
      maximum: 1000
      default: 100
responses:
  '200':
    description: Failed webhook deliveries
    content:
      application/json:
        schema:
          type: object
          properties:
            deliveries:
              type: array
              items:
                $ref: '#/components/schemas/WebhookDLQ'
            failed_attempts:
              type: array
              items:
                $ref: '#/components/schemas/WebhookDelivery'
          required: [deliveries, failed_attempts]
  '400':
    description: Invalid webhook id or limit
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    description: Missing or invalid administrator token
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Webhook not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    description: Webhook management is not configured
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/webhooks/{id}/dlq/{delivery_id}/retry",
			Handle:  (*Server).retryWebhookDLQ,
			Doc: `
summary: Redeliver one dead-lettered webhook payload
operationId: retryWebhookDLQ
security:
  - WebhookAdminAuth: []
parameters:
  - $ref: '#/components/parameters/WebhookID'
  - name: delivery_id
    in: path
    required: true
    schema:
      type: integer
      minimum: 1
responses:
  '200':
    description: The endpoint accepted the payload and the entry was removed
    content:
      application/json:
        schema:
          type: object
          properties:
            status:
              type: string
              example: delivered
          required: [status]
  '400':
    $ref: '#/components/responses/InvalidRequest'
  '401':
    $ref: '#/components/responses/Unauthorized'
  '404':
    description: No such dead-letter entry
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    $ref: '#/components/responses/WebhooksNotConfigured'`,
		},
		{
			Method:  "DELETE",
			Pattern: "/v1/webhooks/{id}",
			Handle:  (*Server).deleteWebhook,
			Doc: `
summary: Delete a webhook owned by the API key
operationId: deleteWebhook
security:
  - WebhookAdminAuth: []
  - WebhookOwnerAuth: []
parameters:
  - name: id
    in: path
    required: true
    schema:
      type: integer
      minimum: 1
responses:
  '204':
    description: Webhook deleted
  '400':
    description: Invalid webhook ID
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    description: Missing or invalid API key
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '403':
    description: The API key does not own this webhook
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Webhook not found or already deleted
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "POST",
			Pattern: "/v1/coverage-webhooks",
			Handle:  (*Server).createCoverageWebhook,
			Doc: `
summary: Register a coverage-threshold webhook
description: >-
  Requires Authorization: Bearer <WEBHOOK_ADMIN_TOKEN>. When the
  asset's coverage falls below min_bps, using reports of at least
  min_tier, the indexer POSTs JSON to url with
  X-Plimsoll-Signature: sha256=<hex HMAC-SHA256 of the body keyed with
  WEBHOOK_SIGNING_SECRET> and X-Plimsoll-Delivery: <delivery id>.
  One alert is sent per crossing, re-armed when coverage recovers;
  failed deliveries are retried with exponential backoff, at most five
  attempts in total.
operationId: createCoverageWebhook
security:
  - WebhookAdminAuth: []
requestBody:
  required: true
  content:
    application/json:
      schema:
        $ref: '#/components/schemas/CoverageWebhookRequest'
responses:
  '201':
    description: Webhook registered
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/CoverageWebhook'
  '400':
    description: Invalid body or thresholds
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    description: Missing or invalid admin token
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    description: Webhook administration is disabled
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
		{
			Method:  "DELETE",
			Pattern: "/v1/coverage-webhooks/{id}",
			Handle:  (*Server).deleteCoverageWebhook,
			Doc: `
summary: Remove a webhook registration
description: 'Requires Authorization: Bearer <WEBHOOK_ADMIN_TOKEN>.'
operationId: deleteCoverageWebhook
security:
  - WebhookAdminAuth: []
parameters:
  - name: id
    in: path
    required: true
    schema:
      type: integer
responses:
  '204':
    description: Webhook and its delivery log removed
  '400':
    description: Invalid id
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '401':
    description: Missing or invalid admin token
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '404':
    description: Webhook not found
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'
  '503':
    description: Webhook administration is disabled
    content:
      application/json:
        schema:
          $ref: '#/components/schemas/ErrorResponse'`,
		},
	}
	v2Routes := make([]route, 0, len(routes))
	for _, rt := range routes {
		if !strings.HasPrefix(rt.Pattern, "/v1/") {
			continue
		}
		v2 := rt
		v2.Pattern = strings.Replace(rt.Pattern, "/v1/", "/v2/", 1)
		v2.ServedBy = strings.Replace(rt.ServedBy, "/v1/", "/v2/", 1)
		v2.Doc = strings.ReplaceAll(rt.Doc, "/v1/", "/v2/")
		v2Routes = append(v2Routes, v2)
	}
	for i := range routes {
		if strings.HasPrefix(routes[i].Pattern, "/v1/") {
			routes[i].Doc = "\ndeprecated: true" + routes[i].Doc
		}
	}
	return append(routes, v2Routes...)
}
