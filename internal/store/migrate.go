package store

import (
	"context"
	"embed"
	"fmt"
	"io/fs"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

//go:embed migrations/*.sql
var embeddedMigrations embed.FS

// migrationLockKey is the advisory lock that serialises migrations between
// instances starting at the same time. It must differ from posterLockKey.
const migrationLockKey = int64(0x706c696d2d6d6967) // "plim-mig" in hex ASCII

var migrationFileName = regexp.MustCompile(`^([0-9]{4})_([a-z0-9_]+)\.sql$`)

type migration struct {
	Version     int
	Name        string
	SQL         string
	RollbackSQL string
}

// key is how a migration is recorded: its version alone does not identify it.
func (m migration) key() string {
	return fmt.Sprintf("%04d_%s", m.Version, m.Name)
}

// loadMigrations reads the migration files at the root of fsys and returns
// them in version order, migrations sharing a version in name order. Misnamed
// files, duplicate names and gaps are errors, so a typo cannot silently skip a
// migration.
func loadMigrations(fsys fs.FS) ([]migration, error) {
	entries, err := fs.ReadDir(fsys, ".")
	if err != nil {
		return nil, fmt.Errorf("read migrations: %w", err)
	}
	var out []migration
	seen := map[string]bool{}
	for _, e := range entries {
		m := migrationFileName.FindStringSubmatch(e.Name())
		if e.IsDir() || m == nil {
			return nil, fmt.Errorf("migration %q is not named NNNN_description.sql", e.Name())
		}
		version, err := strconv.Atoi(m[1])
		if err != nil {
			return nil, fmt.Errorf("migration %q: %w", e.Name(), err)
		}
		if version == 0 {
			return nil, fmt.Errorf("migration %q: versions start at 0001", e.Name())
		}
		if seen[m[2]] {
			return nil, fmt.Errorf("two migrations are named %q", m[2])
		}
		seen[m[2]] = true
		body, err := fs.ReadFile(fsys, e.Name())
		if err != nil {
			return nil, fmt.Errorf("read migration %q: %w", e.Name(), err)
		}
		out = append(out, migration{Version: version, Name: m[2], SQL: string(body)})
	}
	for i := range out {
		rbName := fmt.Sprintf("%04d_%s.down.sql", out[i].Version, out[i].Name)
		if rbBody, err := fs.ReadFile(fsys, rbName); err == nil {
			out[i].RollbackSQL = string(rbBody)
		}
	}
	// Versions must cover 1..N without gaps. Equal versions are allowed and run
	// in name order: they are changes that landed together from separate
	// branches, and their names are what tell them apart in schema_migrations.
	sort.Slice(out, func(i, j int) bool {
		if out[i].Version != out[j].Version {
			return out[i].Version < out[j].Version
		}
		return out[i].Name < out[j].Name
	})
	if len(out) > 0 && out[0].Version != 1 {
		return nil, fmt.Errorf("migration 0001 is missing")
	}
	for i := 1; i < len(out); i++ {
		prev, cur := out[i-1].Version, out[i].Version
		if cur != prev && cur != prev+1 {
			return nil, fmt.Errorf("migration %04d is missing", prev+1)
		}
	}
	return out, nil
}

// migrate applies the pending migrations in fsys inside one transaction.
//
// The transaction first takes migrationLockKey, so an instance starting while
// another migrates waits for it to commit and then finds nothing left to do.
// Either every pending migration is applied and recorded or, on any error,
// none is. Statements that refuse to run in a transaction (CREATE INDEX
// CONCURRENTLY, for example) cannot be used in a migration.
func migrate(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) error {
	migrations, err := loadMigrations(fsys)
	if err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin migrations: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLockKey); err != nil {
		return fmt.Errorf("lock migrations: %w", err)
	}
	if _, err := tx.Exec(ctx, `
		CREATE TABLE IF NOT EXISTS schema_migrations (
		    name        TEXT PRIMARY KEY,
		    version     INTEGER NOT NULL,
		    applied_at  TIMESTAMPTZ NOT NULL DEFAULT now()
		)`); err != nil {
		return fmt.Errorf("create schema_migrations: %w", err)
	}
	// A database migrated before versions could repeat recorded them by version
	// alone. Its rows already carry the name, so re-key the table in place on
	// name: every applied migration stays applied, and two migrations that share
	// a version can both be recorded.
	if _, err := tx.Exec(ctx, `
		DO $$
		BEGIN
		    IF EXISTS (
		        SELECT 1 FROM pg_constraint
		        WHERE conrelid = 'schema_migrations'::regclass
		          AND contype = 'p'
		          AND pg_get_constraintdef(oid) = 'PRIMARY KEY (version)'
		    ) THEN
		        ALTER TABLE schema_migrations DROP CONSTRAINT schema_migrations_pkey;
		        ALTER TABLE schema_migrations ADD CONSTRAINT schema_migrations_name_key UNIQUE (name);
		    END IF;
		END $$`); err != nil {
		return fmt.Errorf("re-key schema_migrations: %w", err)
	}

	applied, err := appliedMigrations(ctx, tx)
	if err != nil {
		return err
	}

	for _, m := range pendingMigrations(migrations, applied) {
		if _, err := tx.Exec(ctx, m.SQL); err != nil {
			return fmt.Errorf("apply migration %04d_%s: %w", m.Version, m.Name, err)
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO schema_migrations (name, version) VALUES ($1, $2)
			 ON CONFLICT (name) DO UPDATE SET version = EXCLUDED.version`, m.Name, m.Version); err != nil {
			return fmt.Errorf("record migration %04d_%s: %w", m.Version, m.Name, err)
		}
	}
	if err := tx.Commit(ctx); err != nil {
		return fmt.Errorf("commit migrations: %w", err)
	}
	return nil
}

// appliedMigrations returns the names recorded in schema_migrations.
func appliedMigrations(ctx context.Context, tx pgx.Tx) (map[string]bool, error) {
	rows, err := tx.Query(ctx, `SELECT name FROM schema_migrations`)
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	names, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("read schema_migrations: %w", err)
	}
	applied := make(map[string]bool, len(names))
	for _, name := range names {
		// Before migrations were recorded by name, the ones sharing a version
		// were recorded as one row with their names joined by commas. Reading
		// such a row as a single name would run those migrations again.
		for _, n := range strings.Split(name, ",") {
			applied[n] = true
		}
	}
	return applied, nil
}

// pendingMigrations returns the migrations not in applied, in the order they run.
func pendingMigrations(migrations []migration, applied map[string]bool) []migration {
	var out []migration
	for _, m := range migrations {
		if !applied[m.Name] {
			out = append(out, m)
		}
	}
	return out
}

// PendingMigration is a migration a database has not applied yet.
type PendingMigration struct {
	// Name is the file name without its extension, such as 0005_disputes.
	Name string
	SQL  string
}

// PreviewMigrations returns the migrations RunMigrations would apply, in order,
// without running them (#359). It works in a read-only transaction, so Postgres
// itself refuses any write, and it takes no lock that blocks other sessions.
func PreviewMigrations(ctx context.Context, url string) ([]PendingMigration, error) {
	pool, err := migrationPool(ctx, url)
	if err != nil {
		return nil, err
	}
	defer pool.Close()
	return previewMigrations(ctx, pool, migrationsFS())
}

func previewMigrations(ctx context.Context, pool *pgxpool.Pool, fsys fs.FS) ([]PendingMigration, error) {
	migrations, err := loadMigrations(fsys)
	if err != nil {
		return nil, err
	}
	tx, err := pool.BeginTx(ctx, pgx.TxOptions{AccessMode: pgx.ReadOnly})
	if err != nil {
		return nil, fmt.Errorf("begin migration preview: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	// A database no indexer has started on has no schema_migrations yet.
	var recorded bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('schema_migrations') IS NOT NULL`).Scan(&recorded); err != nil {
		return nil, fmt.Errorf("look up schema_migrations: %w", err)
	}
	applied := map[string]bool{}
	if recorded {
		if applied, err = appliedMigrations(ctx, tx); err != nil {
			return nil, err
		}
	}
	var out []PendingMigration
	for _, m := range pendingMigrations(migrations, applied) {
		out = append(out, PendingMigration{Name: m.key(), SQL: m.SQL})
	}
	return out, nil
}

// RunMigrations connects to the database, applies any pending migrations under
// an advisory lock, and commits them in a single transaction.
func RunMigrations(ctx context.Context, url string) error {
	pool, err := migrationPool(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()
	return migrate(ctx, pool, migrationsFS())
}

// RollbackMigration rolls back the last N applied migrations.
func RollbackMigration(ctx context.Context, url string, steps int) error {
	pool, err := migrationPool(ctx, url)
	if err != nil {
		return err
	}
	defer pool.Close()

	migrations, err := loadMigrations(migrationsFS())
	if err != nil {
		return err
	}

	tx, err := pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin rollback: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, migrationLockKey); err != nil {
		return fmt.Errorf("lock migrations: %w", err)
	}

	var recorded bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass('schema_migrations') IS NOT NULL`).Scan(&recorded); err != nil {
		return fmt.Errorf("look up schema_migrations: %w", err)
	}
	if !recorded {
		return fmt.Errorf("no applied migrations to rollback")
	}

	rows, err := tx.Query(ctx, `SELECT name FROM schema_migrations ORDER BY applied_at DESC, version DESC`)
	if err != nil {
		return fmt.Errorf("read schema_migrations: %w", err)
	}
	appliedNames, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("read schema_migrations: %w", err)
	}

	mMap := make(map[string]migration)
	for _, m := range migrations {
		mMap[m.key()] = m
	}

	rolledBack := 0
	for _, name := range appliedNames {
		if rolledBack >= steps {
			break
		}
		m, ok := mMap[name]
		if !ok {
			// Fallback if name in DB doesn't match key exactly but matches Name
			found := false
			for _, mig := range migrations {
				if mig.Name == name {
					m = mig
					found = true
					break
				}
			}
			if !found {
				return fmt.Errorf("migration %q not found in definition", name)
			}
		}

		if m.RollbackSQL == "" {
			return fmt.Errorf("migration %04d_%s has no rollback script", m.Version, m.Name)
		}

		if _, err := tx.Exec(ctx, m.RollbackSQL); err != nil {
			return fmt.Errorf("rollback migration %04d_%s: %w", m.Version, m.Name, err)
		}

		if _, err := tx.Exec(ctx, `DELETE FROM schema_migrations WHERE name = $1`, name); err != nil {
			return fmt.Errorf("remove migration record %s: %w", name, err)
		}
		rolledBack++
	}

	if rolledBack == 0 {
		return fmt.Errorf("no migrations rolled back")
	}

	return tx.Commit(ctx)
}

func migrationPool(ctx context.Context, url string) (*pgxpool.Pool, error) {
	cfg, err := pgxpool.ParseConfig(url)
	if err != nil {
		return nil, fmt.Errorf("parse database url: %w", err)
	}
	cfg.ConnConfig.RuntimeParams["timezone"] = "UTC"
	pool, err := pgxpool.NewWithConfig(ctx, cfg)
	if err != nil {
		return nil, fmt.Errorf("connect: %w", err)
	}

	if err := pool.Ping(ctx); err != nil {
		pool.Close()
		return nil, fmt.Errorf("ping: %w", err)
	}
	return pool, nil
}

// migrationsFS is the migrations directory compiled into the binary.
func migrationsFS() fs.FS {
	sub, err := fs.Sub(embeddedMigrations, "migrations")
	if err != nil {
		// fs.Sub only fails for an invalid path, and "migrations" is a constant.
		panic(err)
	}
	return sub
}
