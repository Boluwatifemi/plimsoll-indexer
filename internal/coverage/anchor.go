package coverage

import "time"

// Outcomes of checking a reporter's stellar.toml anchor.
const (
	// AnchorVerified: the account's home_domain serves a stellar.toml that lists
	// the account, so the account and the domain name each other.
	AnchorVerified = "verified"
	// AnchorNotListed: the stellar.toml was read and does not list the account.
	AnchorNotListed = "not_listed"
	// AnchorNoHomeDomain: the account names no domain.
	AnchorNoHomeDomain = "no_home_domain"
	// AnchorError: the named domain is invalid or its stellar.toml could not be
	// read.
	AnchorError = "error"
)

// ReporterAnchor is the result of the last anchor check of one reporter.
type ReporterAnchor struct {
	Status     string `json:"status"`
	HomeDomain string `json:"home_domain"`
	// Error explains AnchorError. It is for operators and is not served: it can
	// describe the indexer's own network.
	Error     string    `json:"-"`
	CheckedAt time.Time `json:"checked_at"`
	// VerifiedAt is the last time this HomeDomain verified, kept when a later
	// check fails.
	VerifiedAt *time.Time `json:"verified_at"`
}
