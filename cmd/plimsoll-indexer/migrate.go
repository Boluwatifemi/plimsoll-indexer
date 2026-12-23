package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/config"
	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

// runMigrateCommand applies the pending schema migrations. With -dry-run it
// prints them, SQL included, and changes nothing.
func runMigrateCommand(args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	dbURLFlag := fs.String("database-url", "", "PostgreSQL database URL (defaults to DATABASE_URL env)")
	dryRun := fs.Bool("dry-run", false, "print the pending migrations and their SQL without applying them")
	rollback := fs.Bool("rollback", false, "rollback the last applied migration")
	steps := fs.Int("steps", 1, "number of migrations to rollback when using --rollback")
	fs.SetOutput(stderr)
	if err := fs.Parse(args); err != nil {
		return 1
	}

	dbURL := *dbURLFlag
	if dbURL == "" {
		cfg, err := config.Load()
		if err == nil {
			dbURL = cfg.DatabaseURL
		} else {
			dbURL = os.Getenv("DATABASE_URL")
		}
	}
	if dbURL == "" {
		fmt.Fprintln(stderr, "migrate: DATABASE_URL is not set")
		return 1
	}

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()

	if *dryRun {
		pending, err := store.PreviewMigrations(ctx, dbURL)
		if err != nil {
			fmt.Fprintf(stderr, "migrate: %v\n", err)
			return 1
		}
		printPendingMigrations(stdout, pending)
		return 0
	}

	if *rollback {
		if err := store.RollbackMigration(ctx, dbURL, *steps); err != nil {
			fmt.Fprintf(stderr, "migrate: %v\n", err)
			return 1
		}
		fmt.Fprintln(stdout, "migrate: rollback completed successfully")
		return 0
	}

	if err := store.RunMigrations(ctx, dbURL); err != nil {
		fmt.Fprintf(stderr, "migrate: %v\n", err)
		return 1
	}

	fmt.Fprintln(stdout, "migrate: schema is up to date")
	return 0
}

// printPendingMigrations writes valid SQL: everything but the migrations
// themselves is a comment, so the output can be reviewed or run by hand.
func printPendingMigrations(w io.Writer, pending []store.PendingMigration) {
	if len(pending) == 0 {
		fmt.Fprintln(w, "-- dry run: schema is up to date, nothing to apply")
		return
	}
	fmt.Fprintf(w, "-- dry run: %d pending migration(s), nothing was applied\n", len(pending))
	for _, m := range pending {
		fmt.Fprintf(w, "--   %s\n", m.Name)
	}
	for _, m := range pending {
		fmt.Fprintf(w, "\n-- ==== %s ====\n%s\n", m.Name, strings.TrimSpace(m.SQL))
	}
}
