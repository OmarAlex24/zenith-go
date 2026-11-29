package zenith

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

type dbSchemaTestDriver struct{}

func (dbSchemaTestDriver) Open(string) (driver.Conn, error) {
	return nil, errors.New("db schema test driver requires OpenDB connector")
}

type dbSchemaTestConnector struct {
	value         driver.Value
	err           error
	block         bool
	ignoreContext bool
	query         string
	driver        driver.Driver
}

func (c *dbSchemaTestConnector) Connect(context.Context) (driver.Conn, error) {
	return &dbSchemaTestConn{connector: c}, nil
}

func (c *dbSchemaTestConnector) Driver() driver.Driver {
	if c.driver != nil {
		return c.driver
	}
	return dbSchemaTestDriver{}
}

type dbSchemaTestConn struct {
	connector *dbSchemaTestConnector
}

func (c *dbSchemaTestConn) Prepare(string) (driver.Stmt, error) {
	return nil, errors.New("prepare is not supported")
}

func (c *dbSchemaTestConn) Close() error { return nil }

func (c *dbSchemaTestConn) Begin() (driver.Tx, error) {
	return nil, errors.New("transactions are not supported")
}

func (c *dbSchemaTestConn) QueryContext(ctx context.Context, query string, _ []driver.NamedValue) (driver.Rows, error) {
	c.connector.query = query
	if c.connector.block {
		if c.connector.ignoreContext {
			time.Sleep(250 * time.Millisecond)
			return nil, errors.New("driver ignored context cancellation")
		}
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if c.connector.err != nil {
		return nil, c.connector.err
	}
	return &dbSchemaTestRows{values: [][]driver.Value{{c.connector.value}}}, nil
}

var _ driver.QueryerContext = (*dbSchemaTestConn)(nil)

type dbSchemaTestRows struct {
	values [][]driver.Value
	index  int
}

func (r *dbSchemaTestRows) Columns() []string { return []string{"snapshot"} }
func (r *dbSchemaTestRows) Close() error      { return nil }
func (r *dbSchemaTestRows) Next(dest []driver.Value) error {
	if r.index >= len(r.values) {
		return io.EOF
	}
	copy(dest, r.values[r.index])
	r.index++
	return nil
}

func openDbSchemaTestDB(connector *dbSchemaTestConnector) *sql.DB {
	return sql.OpenDB(connector)
}

func dbSchemaSnapshotFixture() *DbSchemaSnapshotInput {
	return &DbSchemaSnapshotInput{
		DBName:      "appdb",
		DBSystem:    "postgresql",
		Environment: "test",
		Release:     "1.2.3",
		Tables: []DbTableMeta{{
			Schema:           "public",
			Name:             "orders",
			RowEstimate:      1200,
			DeadTuples:       4,
			TableBytes:       65536,
			IndexBytes:       16384,
			SeqScan:          8,
			IdxScan:          900,
			NTupIns:          1000,
			NTupUpd:          200,
			NTupDel:          3,
			LastAutovacuumMS: 1764000000000,
			Columns: []DbColumnMeta{
				{Name: "id", DataType: "uuid", Nullable: false, HasDefault: true, IsPrimaryKey: true},
				{Name: "customer_id", DataType: "uuid", Nullable: false, HasDefault: false, IsPrimaryKey: false},
			},
			Constraints: []DbConstraintMeta{
				{Name: "orders_pkey", Kind: "primary_key", Columns: []string{"id"}, RefColumns: []string{}},
				{Name: "orders_customer_id_fkey", Kind: "foreign_key", Columns: []string{"customer_id"}, RefSchema: "public", RefTable: "customers", RefColumns: []string{"id"}},
			},
			Indexes: []DbIndexMeta{{
				Name:       "orders_customer_id_idx",
				Columns:    []string{"customer_id"},
				IsUnique:   false,
				IsPrimary:  false,
				IsValid:    true,
				IdxScan:    42,
				IndexBytes: 16384,
				Definition: "CREATE INDEX orders_customer_id_idx ON public.orders USING btree (customer_id)",
			}},
		}},
	}
}

func TestPostgresSchemaSnapshotSQLUsesOnlyCatalogMetadata(t *testing.T) {
	for _, required := range []string{
		"information_schema.tables",
		"information_schema.columns",
		"pg_catalog.pg_constraint",
		"pg_catalog.pg_indexes",
		"pg_catalog.pg_stat_user_tables",
		"pg_catalog.pg_stat_user_indexes",
		"pg_catalog.pg_class",
		"pg_catalog.pg_namespace",
	} {
		if !strings.Contains(PostgresSchemaSnapshotSQL, required) {
			t.Fatalf("PostgresSchemaSnapshotSQL does not reference %s", required)
		}
	}
	for _, excluded := range []string{"pg_catalog", "information_schema", "pg_toast"} {
		if !strings.Contains(PostgresSchemaSnapshotSQL, excluded) {
			t.Fatalf("PostgresSchemaSnapshotSQL does not exclude %s", excluded)
		}
	}
}

func TestCollectPostgresSchemaSnapshotParsesDriverJSONAndAppliesOptions(t *testing.T) {
	fixture := dbSchemaSnapshotFixture()
	fixture.DBName = ""
	fixture.Environment = ""
	fixture.Release = ""
	payload, err := json.Marshal(fixture)
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}
	connector := &dbSchemaTestConnector{value: payload}
	db := openDbSchemaTestDB(connector)
	defer db.Close()

	snapshot, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{
		DBName:       "override-db",
		Environment:  "production",
		Release:      "2026.11.28",
		CapturedAtMS: 1764000000123,
		Timeout:      time.Second,
	})
	if err != nil {
		t.Fatalf("CollectPostgresSchemaSnapshot: %v", err)
	}
	if connector.query != PostgresSchemaSnapshotSQL {
		t.Fatal("CollectPostgresSchemaSnapshot did not execute PostgresSchemaSnapshotSQL")
	}
	if snapshot.DBName != "override-db" || snapshot.Environment != "production" || snapshot.Release != "2026.11.28" {
		t.Fatalf("metadata options were not applied: %+v", snapshot)
	}
	if snapshot.DBSystem != "postgresql" || snapshot.CapturedAtMS != 1764000000123 {
		t.Fatalf("db_system/captured_at_ms mismatch: %+v", snapshot)
	}
	if len(snapshot.Tables) != 1 || snapshot.Tables[0].Name != "orders" {
		t.Fatalf("unexpected tables: %+v", snapshot.Tables)
	}
	if snapshot.Tables[0].Columns[0].IsPrimaryKey != true || snapshot.Tables[0].Indexes[0].IdxScan != 42 {
		t.Fatalf("unexpected nested metadata: %+v", snapshot.Tables[0])
	}
}

func TestCollectPostgresSchemaSnapshotAcceptsStringAndEnvelopeJSON(t *testing.T) {
	payload, err := json.Marshal(dbSchemaSnapshotFixture())
	if err != nil {
		t.Fatalf("marshal fixture: %v", err)
	}

	for name, value := range map[string]driver.Value{
		"string":   string(payload),
		"envelope": []byte(`{"snapshot":` + string(payload) + `}`),
	} {
		t.Run(name, func(t *testing.T) {
			db := openDbSchemaTestDB(&dbSchemaTestConnector{value: value})
			defer db.Close()
			snapshot, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{})
			if err != nil {
				t.Fatalf("CollectPostgresSchemaSnapshot: %v", err)
			}
			if len(snapshot.Tables) != 1 || snapshot.Tables[0].Name != "orders" {
				t.Fatalf("unexpected snapshot: %+v", snapshot)
			}
		})
	}
}

func TestCollectPostgresSchemaSnapshotNilAndMalformedInputsReturnErrors(t *testing.T) {
	if _, err := CollectPostgresSchemaSnapshot(context.Background(), nil, DbSchemaSnapshotOptions{}); err == nil {
		t.Fatal("nil db must return an error")
	}

	db := openDbSchemaTestDB(&dbSchemaTestConnector{value: []byte(`{"tables":`)})
	if _, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{}); err == nil {
		t.Fatal("malformed JSON must return an error")
	}
	db.Close()

	db = openDbSchemaTestDB(&dbSchemaTestConnector{err: errors.New("driver failure")})
	if _, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{}); err == nil {
		t.Fatal("driver failure must return an error")
	}
	db.Close()
}

func TestCollectPostgresSchemaSnapshotEnforcesTimeoutWhenDriverIgnoresContext(t *testing.T) {
	db := openDbSchemaTestDB(&dbSchemaTestConnector{block: true, ignoreContext: true})
	defer db.Close()

	start := time.Now()
	_, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{Timeout: time.Millisecond})
	if err == nil {
		t.Fatal("non-cancellable query must return a timeout error")
	}
	if elapsed := time.Since(start); elapsed < 90*time.Millisecond || elapsed > 200*time.Millisecond {
		t.Fatalf("query timeout was not clamped near 100ms; elapsed=%s", elapsed)
	}
}

func TestCollectPostgresSchemaSnapshotRespectsTighterContextDeadline(t *testing.T) {
	db := openDbSchemaTestDB(&dbSchemaTestConnector{block: true})
	defer db.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()

	start := time.Now()
	_, err := CollectPostgresSchemaSnapshot(ctx, db, DbSchemaSnapshotOptions{Timeout: 10 * time.Second})
	if err == nil {
		t.Fatal("blocked query must return a timeout error")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("query did not respect tighter context deadline; elapsed=%s", elapsed)
	}
}

type dbSchemaPushRequest struct {
	method        string
	path          string
	authorization string
	contentType   string
	body          []byte
}

func dbSchemaPushRecorder(t *testing.T, status int, response string) (*httptest.Server, <-chan dbSchemaPushRequest, *atomic.Int32) {
	t.Helper()
	requests := make(chan dbSchemaPushRequest, 8)
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusInternalServerError)
			return
		}
		calls.Add(1)
		requests <- dbSchemaPushRequest{
			method:        r.Method,
			path:          r.URL.Path,
			authorization: r.Header.Get("Authorization"),
			contentType:   r.Header.Get("Content-Type"),
			body:          body,
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(response))
	}))
	t.Cleanup(server.Close)
	return server, requests, &calls
}

func receiveDbSchemaPushRequest(t *testing.T, requests <-chan dbSchemaPushRequest) dbSchemaPushRequest {
	t.Helper()
	select {
	case req := <-requests:
		return req
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for schema snapshot push request")
		return dbSchemaPushRequest{}
	}
}

func dbSchemaPushAck() string {
	return `{"status":"ok","project_id":"project_1","snapshot_id":"018f-example","db_name":"appdb","db_system":"postgresql","captured_at_ms":1764000000100,"schema_hash":"` + strings.Repeat("a", 64) + `","table_count":1,"retained_snapshots":1}`
}

func TestPushDbSchemaSnapshotUsesOTLPKeyAndPostsWirePayload(t *testing.T) {
	server, requests, _ := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.APIKey = "zn_ing_browser"
		cfg.OTLPKey = "zn_ai_server"
	})
	defer func() { _ = client.Close(context.Background()) }()

	snapshot := dbSchemaSnapshotFixture()
	ack, err := client.PushDbSchemaSnapshot(context.Background(), snapshot)
	if err != nil {
		t.Fatalf("PushDbSchemaSnapshot: %v", err)
	}
	if ack.Status != "ok" || ack.ProjectID != "project_1" || ack.TableCount != 1 {
		t.Fatalf("unexpected ack: %+v", ack)
	}

	req := receiveDbSchemaPushRequest(t, requests)
	if req.method != http.MethodPost || req.path != "/api/db/schema-snapshot" {
		t.Fatalf("unexpected request %s %s", req.method, req.path)
	}
	if req.authorization != "Bearer zn_ai_server" {
		t.Fatalf("Authorization = %q; browser ingest key must not be used", req.authorization)
	}
	if req.contentType != "application/json" {
		t.Fatalf("Content-Type = %q", req.contentType)
	}

	var body map[string]any
	if err := json.Unmarshal(req.body, &body); err != nil {
		t.Fatalf("decode pushed body: %v\nbody: %s", err, req.body)
	}
	if body["db_name"] != "appdb" || body["db_system"] != "postgresql" {
		t.Fatalf("unexpected top-level wire keys: %v", body)
	}
	tables, ok := body["tables"].([]any)
	if !ok || len(tables) != 1 {
		t.Fatalf("tables must be a non-null array: %s", req.body)
	}
	table := tables[0].(map[string]any)
	if table["row_estimate"].(float64) != 1200 || table["columns"].([]any)[0].(map[string]any)["is_primary_key"] != true {
		t.Fatalf("unexpected table payload: %v", table)
	}
}

func TestPushDbSchemaSnapshotNeverFallsBackToBrowserAPIKey(t *testing.T) {
	server, _, calls := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.APIKey = "zn_ing_browser"
		cfg.OTLPKey = ""
	})
	defer func() { _ = client.Close(context.Background()) }()

	_, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
	if err == nil || !strings.Contains(err.Error(), "OTLPKey") {
		t.Fatalf("missing OTLPKey error = %v", err)
	}
	if calls.Load() != 0 {
		t.Fatalf("request was sent despite missing OTLPKey; calls=%d", calls.Load())
	}
}

func TestPushDbSchemaSnapshotNilInputsAndServerFailuresReturnErrors(t *testing.T) {
	var nilClient *Client
	if _, err := nilClient.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture()); err == nil {
		t.Fatal("nil client must return an error")
	}

	server, _, _ := dbSchemaPushRecorder(t, http.StatusInternalServerError, `{"error":"boom"}`)
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()

	if _, err := client.PushDbSchemaSnapshot(context.Background(), nil); err == nil {
		t.Fatal("nil snapshot must return an error")
	}
	if _, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture()); err == nil || !strings.Contains(err.Error(), "HTTP 500") {
		t.Fatalf("HTTP 500 error = %v", err)
	}
}

func TestPushDbSchemaSnapshotRespectsContextTimeout(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-r.Context().Done():
		case <-time.After(300 * time.Millisecond):
		}
	}))
	defer server.Close()
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err := client.PushDbSchemaSnapshot(ctx, dbSchemaSnapshotFixture())
	if err == nil {
		t.Fatal("blocked push must return a timeout error")
	}
	if elapsed := time.Since(start); elapsed > 100*time.Millisecond {
		t.Fatalf("push did not respect tighter context deadline; elapsed=%s", elapsed)
	}
}

func TestNormalizeDbSchemaSnapshotUsesEmptyArraysAndClampsCounters(t *testing.T) {
	input := &DbSchemaSnapshotInput{Tables: []DbTableMeta{{
		Name:        "orders",
		RowEstimate: -10,
		Constraints: []DbConstraintMeta{{Name: "orders_pkey", Kind: "PRIMARY_KEY"}},
		Indexes:     []DbIndexMeta{{Name: "idx", IdxScan: -3, IndexBytes: -2}},
	}}}
	normalized := normalizeDbSchemaSnapshot(input)
	payload, err := json.Marshal(normalized)
	if err != nil {
		t.Fatalf("marshal normalized snapshot: %v", err)
	}
	text := string(payload)
	for _, required := range []string{`"columns":[]`, `"constraints":[{"name":"orders_pkey","kind":"primary_key","columns":[],"ref_columns":[]}`, `"indexes":[{"name":"idx","columns":[]`} {
		if !strings.Contains(text, required) {
			t.Fatalf("normalized payload missing %s: %s", required, text)
		}
	}
	if normalized.Tables[0].RowEstimate != 0 || normalized.Tables[0].Indexes[0].IdxScan != 0 {
		t.Fatalf("negative counters were not clamped: %+v", normalized.Tables[0])
	}
}
