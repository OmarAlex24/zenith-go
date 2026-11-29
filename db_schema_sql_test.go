package zenith

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const postgresSchemaSnapshotSQLFixture = "postgres_schema_snapshot.sql"

func TestPostgresSchemaSnapshotSQLMatchesCanonicalFixture(t *testing.T) {
	data, err := os.ReadFile(filepath.Join("testdata", postgresSchemaSnapshotSQLFixture))
	if err != nil {
		t.Fatalf("read canonical schema snapshot SQL: %v", err)
	}
	if PostgresSchemaSnapshotSQL != string(data) {
		t.Fatalf("PostgresSchemaSnapshotSQL (%d bytes) differs from testdata/%s (%d bytes); keep the Go, JS and fixture copies byte-identical",
			len(PostgresSchemaSnapshotSQL), postgresSchemaSnapshotSQLFixture, len(data))
	}
}

func TestPostgresSchemaSnapshotSQLStartsWithMarker(t *testing.T) {
	firstLine, _, _ := strings.Cut(PostgresSchemaSnapshotSQL, "\n")
	if firstLine != "/* zenith:schema-snapshot */" {
		t.Fatalf("first line = %q, want the /* zenith:schema-snapshot */ marker", firstLine)
	}
}

func TestPostgresSchemaSnapshotSQLReadsOnlyPgCatalog(t *testing.T) {
	lower := strings.ToLower(PostgresSchemaSnapshotSQL)
	if strings.Contains(lower, "information_schema") {
		t.Fatal("schema snapshot SQL must not reference information_schema (privilege-filtered and slow)")
	}
	for _, required := range []string{
		"pg_catalog.pg_class",
		"pg_catalog.pg_namespace",
		"pg_catalog.pg_attribute",
		"pg_catalog.pg_constraint",
		"pg_catalog.pg_index",
		"pg_catalog.pg_inherits",
		"pg_catalog.pg_depend",
	} {
		if !strings.Contains(PostgresSchemaSnapshotSQL, required) {
			t.Errorf("schema snapshot SQL is missing %s", required)
		}
	}
	if strings.Contains(lower, "select *") {
		t.Error("schema snapshot SQL must not use SELECT *")
	}
}

func TestPostgresSchemaSnapshotSQLIsTemplateLiteralSafe(t *testing.T) {
	// The JS SDK embeds the same text in a template literal; these characters
	// would change its value or break the byte-for-byte parity.
	for _, forbidden := range []string{"\\", "`", "${"} {
		if strings.Contains(PostgresSchemaSnapshotSQL, forbidden) {
			t.Errorf("schema snapshot SQL must not contain %q", forbidden)
		}
	}
	if strings.Contains(PostgresSchemaSnapshotSQL, ";") {
		t.Error("schema snapshot SQL must be a single statement without semicolons")
	}
}

func TestPostgresSchemaSnapshotSQLExcludesDerivedRelations(t *testing.T) {
	for _, required := range []string{
		"_timescaledb",
		"timescaledb_information",
		"timescaledb_experimental",
		"relispartition",
		"pg_inherits",
		"relpersistence <> 't'",
		"deptype = 'e'",
		"conparentid = 0",
		"cls.oid >= 16384",
	} {
		if !strings.Contains(PostgresSchemaSnapshotSQL, required) {
			t.Errorf("schema snapshot SQL is missing exclusion %q", required)
		}
	}
}

func TestPostgresSchemaSnapshotSQLEmitsHelperFields(t *testing.T) {
	for _, required := range []string{"'partition_count'", "'predicate'", "pg_catalog.pg_get_indexdef(", "pg_catalog.pg_get_expr(idx.indpred, idx.indrelid)"} {
		if !strings.Contains(PostgresSchemaSnapshotSQL, required) {
			t.Errorf("schema snapshot SQL is missing %s", required)
		}
	}
}
