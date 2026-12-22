package store

import (
	"context"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/jackc/pgx/v5"
)

const productionSeed = "testdata/production_seed.sql"

// breakingMarker in a new migration accepts that it removes, retypes or newly
// requires a column the deployed release uses.
var breakingMarker = regexp.MustCompile(`(?m)^-- compat: breaking \S+`)

type columnInfo struct {
	Type     string
	Required bool // an INSERT that does not name it fails
}

func readColumns(t *testing.T, url string) map[string]columnInfo {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, `
		SELECT c.table_name || '.' || c.column_name,
		       c.udt_name || COALESCE('(' || c.numeric_precision || ',' || c.numeric_scale || ')', ''),
		       c.is_nullable = 'NO' AND c.column_default IS NULL AND c.is_identity = 'NO' AND c.is_generated = 'NEVER'
		FROM information_schema.columns c JOIN information_schema.tables t USING (table_schema, table_name)
		WHERE c.table_schema = 'public' AND t.table_type = 'BASE TABLE' AND c.table_name <> 'schema_migrations'`)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]columnInfo{}
	var name string
	var c columnInfo
	if _, err := pgx.ForEachRow(rows, []any{&name, &c.Type, &c.Required}, func() error { out[name] = c; return nil }); err != nil {
		t.Fatal(err)
	}
	return out
}

// rowCounts counts the rows of every table named in columns.
func rowCounts(t *testing.T, url string, columns map[string]columnInfo) map[string]int {
	t.Helper()
	ctx := context.Background()
	conn, err := pgx.Connect(ctx, url)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	out := map[string]int{}
	for name := range columns {
		table, _, _ := strings.Cut(name, ".")
		if _, done := out[table]; done {
			continue
		}
		var n int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{table}.Sanitize()).Scan(&n); err != nil {
			t.Fatal(err)
		}
		out[table] = n
	}
	return out
}

// migrationProblems upgrades a populated database from the base migrations to
// the head ones and returns everything that would go wrong in production.
func migrationProblems(t *testing.T, base, head fs.FS, seed string) []string {
	t.Helper()
	ctx := context.Background()
	baseMigrations, err := loadMigrations(base)
	if err != nil {
		t.Fatalf("base migrations: %v", err)
	}
	headMigrations, err := loadMigrations(head)
	if err != nil {
		return []string{err.Error()}
	}

	// Databases record a migration by name and never run it again, so a merged
	// one must stay as it is.
	var problems []string
	byKey := map[string]string{}
	for _, m := range headMigrations {
		byKey[m.key()] = m.SQL
	}
	merged := map[string]bool{}
	for _, m := range baseMigrations {
		merged[m.key()] = true
		if sql, ok := byKey[m.key()]; !ok {
			problems = append(problems, fmt.Sprintf("merged migration %s was removed or renamed", m.key()))
		} else if sql != m.SQL {
			problems = append(problems, fmt.Sprintf("merged migration %s was edited", m.key()))
		}
	}
	if len(problems) > 0 {
		return problems
	}
	breaking := false
	for _, m := range headMigrations {
		if !merged[m.key()] {
			t.Logf("new migration: %s", m.key())
			breaking = breaking || breakingMarker.MatchString(m.SQL)
		}
	}

	url := newDatabase(t)
	pool := testPool(t, url)
	if err := migrate(ctx, pool, base); err != nil {
		t.Fatalf("build the production schema: %v", err)
	}
	execSQL(t, url, seed)
	before := readColumns(t, url)
	rowsBefore := rowCounts(t, url, before)

	if err := migrate(ctx, pool, head); err != nil {
		return []string{fmt.Sprintf("upgrade a populated database: %v", err)}
	}
	after := readColumns(t, url)
	rowsAfter := rowCounts(t, url, after)

	// The deployed release keeps reading and writing until the new one has
	// taken over, and is what a rollback returns to.
	if !breaking {
		tableKept := map[string]bool{}
		for name := range before {
			table, _, _ := strings.Cut(name, ".")
			tableKept[table] = true
			switch now, ok := after[name]; {
			case !ok:
				problems = append(problems, fmt.Sprintf("column %s was removed", name))
			case now.Type != before[name].Type:
				problems = append(problems, fmt.Sprintf("column %s changed from %s to %s", name, before[name].Type, now.Type))
			case now.Required && !before[name].Required:
				problems = append(problems, fmt.Sprintf("column %s became required", name))
			}
		}
		for name, c := range after {
			table, _, _ := strings.Cut(name, ".")
			if _, old := before[name]; !old && tableKept[table] && c.Required {
				problems = append(problems, fmt.Sprintf("new column %s is required and has no default", name))
			}
		}
		for table, n := range rowsBefore {
			if got, ok := rowsAfter[table]; ok && got < n {
				problems = append(problems, fmt.Sprintf("table %s went from %d to %d rows", table, n, got))
			}
		}
	}

	fresh := newDatabase(t)
	if err := migrate(ctx, testPool(t, fresh), head); err != nil {
		return append(problems, fmt.Sprintf("apply every migration to an empty database: %v", err))
	}
	for _, d := range schemaDiff(schemaOf(t, url), schemaOf(t, fresh)) {
		problems = append(problems, "upgraded and fresh schemas differ: "+d)
	}
	slices.Sort(problems)
	return problems
}

func readSeed(t *testing.T, path string) string {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}

// CI points MIGRATION_BASE_DIR at the migrations of the branch the pull request
// merges into, which is the schema production runs (#370). Run it locally with
// scripts/ci-migration-compat.sh.
func TestMigrationsUpgradeProduction(t *testing.T) {
	dir := os.Getenv("MIGRATION_BASE_DIR")
	if dir == "" {
		t.Skip("MIGRATION_BASE_DIR is not set; run scripts/ci-migration-compat.sh")
	}
	// The base's own seed fits its schema. A base from before the seed existed
	// has the schema the first seed was written for.
	seed := filepath.Join(dir, productionSeed)
	if _, err := os.Stat(seed); os.IsNotExist(err) {
		seed = productionSeed
	}
	for _, p := range migrationProblems(t, os.DirFS(filepath.Join(dir, "migrations")), migrationsFS(), readSeed(t, seed)) {
		t.Error(p)
	}
}

func TestProductionSeedFillsEveryTable(t *testing.T) {
	_, url := openStore(t)
	execSQL(t, url, readSeed(t, productionSeed))
	for table, n := range rowCounts(t, url, readColumns(t, url)) {
		if n == 0 {
			t.Errorf("%s has no row for table %s", productionSeed, table)
		}
	}
}

func TestMigrationProblems(t *testing.T) {
	const create = `CREATE TABLE things (id BIGINT PRIMARY KEY, note TEXT, size INTEGER NOT NULL);`
	const seed = `INSERT INTO things VALUES (1, NULL, 5), (2, 'a', 5)`
	base := fstest.MapFS{"0001_things.sql": {Data: []byte(create)}}
	for name, tc := range map[string]struct {
		first, second string // head's migrations; first defaults to the merged one
		want          string // "" means compatible
	}{
		"nothing new":                  {},
		"nullable column":              {second: `ALTER TABLE things ADD COLUMN extra TEXT`},
		"required column with default": {second: `ALTER TABLE things ADD COLUMN extra TEXT NOT NULL DEFAULT ''`},
		"new table":                    {second: `CREATE TABLE others (id BIGINT PRIMARY KEY)`},
		"merged migration edited":      {first: create + " -- typo", want: "0001_things was edited"},
		"needs an empty table":         {second: `ALTER TABLE things ADD COLUMN extra TEXT NOT NULL`, want: "contains null values"},
		"existing rows violate it":     {second: `CREATE UNIQUE INDEX one_size ON things (size)`, want: "upgrade a populated database"},
		"backfilled but required": {
			second: `ALTER TABLE things ADD COLUMN extra TEXT; UPDATE things SET extra = ''; ALTER TABLE things ALTER COLUMN extra SET NOT NULL`,
			want:   "new column things.extra is required",
		},
		"column dropped":    {second: `ALTER TABLE things DROP COLUMN note`, want: "column things.note was removed"},
		"column retyped":    {second: `ALTER TABLE things ALTER COLUMN size TYPE TEXT`, want: "things.size changed from int4"},
		"rows deleted":      {second: `DELETE FROM things WHERE id = 1`, want: "things went from 2 to 1 rows"},
		"table dropped":     {second: `DROP TABLE things`, want: "column things.id was removed"},
		"declared breaking": {second: "-- compat: breaking note is unused since v0.2.0\nALTER TABLE things DROP COLUMN note"},
		"marker without a reason": {
			second: "-- compat: breaking\nALTER TABLE things DROP COLUMN note", want: "column things.note was removed",
		},
	} {
		t.Run(name, func(t *testing.T) {
			first := create
			if tc.first != "" {
				first = tc.first
			}
			head := fstest.MapFS{"0001_things.sql": {Data: []byte(first)}}
			if tc.second != "" {
				head["0002_change.sql"] = &fstest.MapFile{Data: []byte(tc.second)}
			}
			got := strings.Join(migrationProblems(t, base, head, seed), "\n")
			if tc.want == "" && got != "" || !strings.Contains(got, tc.want) {
				t.Fatalf("problems = %q, want %q", got, tc.want)
			}
		})
	}
}
