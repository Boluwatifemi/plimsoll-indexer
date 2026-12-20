package main

import (
	"bytes"
	"strings"
	"testing"

	"github.com/plimsoll-protocol/plimsoll-indexer/internal/store"
)

func TestPrintPendingMigrations(t *testing.T) {
	var out bytes.Buffer
	printPendingMigrations(&out, nil)
	if !strings.Contains(out.String(), "nothing to apply") {
		t.Fatalf("output %q", out.String())
	}

	out.Reset()
	printPendingMigrations(&out, []store.PendingMigration{
		{Name: "0002_b", SQL: "CREATE TABLE b (n INT);\n"},
		{Name: "0003_c", SQL: "DROP TABLE b;\n"},
	})
	want := `-- dry run: 2 pending migration(s), nothing was applied
--   0002_b
--   0003_c

-- ==== 0002_b ====
CREATE TABLE b (n INT);

-- ==== 0003_c ====
DROP TABLE b;
`
	if out.String() != want {
		t.Fatalf("output:\n%s\nwant:\n%s", out.String(), want)
	}
}

func TestMigrateDryRunReportsConnectionFailure(t *testing.T) {
	var out, errOut bytes.Buffer
	code := runMigrateCommand([]string{"-dry-run", "-database-url", "postgres://u:p@127.0.0.1:1/db?sslmode=disable&connect_timeout=2"}, &out, &errOut)
	if code != 1 || out.Len() != 0 || !strings.HasPrefix(errOut.String(), "migrate: ") {
		t.Fatalf("exit %d, stdout %q, stderr %q", code, out.String(), errOut.String())
	}
}
