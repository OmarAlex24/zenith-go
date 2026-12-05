package zenith

import (
	"bytes"
	"compress/gzip"
	"context"
	"crypto/rand"
	"database/sql"
	"database/sql/driver"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"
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
	method          string
	path            string
	authorization   string
	contentType     string
	contentEncoding string
	body            []byte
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
			method:          r.Method,
			path:            r.URL.Path,
			authorization:   r.Header.Get("Authorization"),
			contentType:     r.Header.Get("Content-Type"),
			contentEncoding: r.Header.Get("Content-Encoding"),
			body:            body,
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

func requireSchemaSnapshotStage(t *testing.T, err error, stage string, statusCode int) *SchemaSnapshotError {
	t.Helper()
	var snapErr *SchemaSnapshotError
	if !errors.As(err, &snapErr) {
		t.Fatalf("error %v (%T) is not a *SchemaSnapshotError", err, err)
	}
	if snapErr.Stage != stage || snapErr.StatusCode != statusCode {
		t.Fatalf("stage/status = %q/%d, want %q/%d (err: %v)", snapErr.Stage, snapErr.StatusCode, stage, statusCode, err)
	}
	if snapErr.Unwrap() == nil || !strings.HasPrefix(snapErr.Error(), "zenith: schema snapshot "+stage) {
		t.Fatalf("unexpected error formatting: %q", snapErr.Error())
	}
	return snapErr
}

// rawPartialIndexSnapshot mirrors the catalog query output, including the
// helper fields (predicate, partition_count) that are not part of the wire.
const rawPartialIndexSnapshot = `{"tables":[{
	"schema":"public","name":"events","row_estimate":10,"dead_tuples":0,"table_bytes":1,"index_bytes":1,
	"seq_scan":0,"idx_scan":0,"n_tup_ins":0,"n_tup_upd":0,"n_tup_del":0,"partition_count":3,
	"columns":[{"name":"id","data_type":"bigint","nullable":false,"has_default":true,"is_primary_key":true}],
	"constraints":[],
	"indexes":[
		{"name":"events_tenant_idx","columns":["tenant_id"],"is_unique":false,"is_primary":false,"is_valid":true,"idx_scan":1,"index_bytes":8192,
		 "definition":"CREATE INDEX events_tenant_idx ON public.events USING btree (tenant_id) WHERE (owner_email = 'alice@example.com'::text)",
		 "predicate":"(owner_email = 'alice@example.com'::text)"},
		{"name":"events_mismatch_idx","columns":["tenant_id"],"is_unique":false,"is_primary":false,"is_valid":true,"idx_scan":1,"index_bytes":8192,
		 "definition":"CREATE INDEX events_mismatch_idx ON public.events USING btree (tenant_id) WHERE (tenant_id = 42)",
		 "predicate":"(tenant_id = 43)"},
		{"name":"events_pkey","columns":["id"],"is_unique":true,"is_primary":true,"is_valid":true,"idx_scan":5,"index_bytes":8192,
		 "definition":"CREATE UNIQUE INDEX events_pkey ON public.events USING btree (id)","predicate":null},
		{"name":"events_legacy_idx","columns":["id"],"is_unique":false,"is_primary":false,"is_valid":true,"idx_scan":0,"index_bytes":8192,
		 "definition":"CREATE INDEX events_legacy_idx ON public.events USING btree (id) WHERE (id > 1000)"}
	]
},{
	"schema":"public","name":"plain","row_estimate":0,"dead_tuples":0,"table_bytes":0,"index_bytes":0,
	"seq_scan":0,"idx_scan":0,"n_tup_ins":0,"n_tup_upd":0,"n_tup_del":0,"partition_count":0,
	"columns":[],"constraints":[],"indexes":[]
}]}`

func TestParsePostgresSchemaSnapshotRedactsPartialIndexPredicates(t *testing.T) {
	snapshot, err := ParsePostgresSchemaSnapshot([]byte(rawPartialIndexSnapshot), DbSchemaSnapshotOptions{Environment: "staging"})
	if err != nil {
		t.Fatalf("ParsePostgresSchemaSnapshot: %v", err)
	}
	if snapshot.Environment != "staging" || snapshot.DBSystem != "postgresql" {
		t.Fatalf("options/defaults not applied: %+v", snapshot)
	}
	indexes := snapshot.Tables[0].Indexes
	if got, want := indexes[0].Definition, "CREATE INDEX events_tenant_idx ON public.events USING btree (tenant_id) WHERE [predicate redacted]"; got != want {
		t.Fatalf("matching predicate definition = %q, want %q", got, want)
	}
	if indexes[1].Definition != "" {
		t.Fatalf("mismatched predicate must omit the definition (fail closed), got %q", indexes[1].Definition)
	}
	if indexes[2].Definition != "CREATE UNIQUE INDEX events_pkey ON public.events USING btree (id)" {
		t.Fatalf("non-partial definition must be preserved, got %q", indexes[2].Definition)
	}
	if indexes[3].Definition != "" {
		t.Fatalf("WHERE without reported predicate must omit the definition, got %q", indexes[3].Definition)
	}
	if snapshot.Tables[0].PartitionCount != 3 || snapshot.Tables[1].PartitionCount != 0 {
		t.Fatalf("partition_count not parsed: %+v", snapshot.Tables)
	}

	wire, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	text := string(wire)
	for _, leaked := range []string{"alice@example.com", `"predicate"`, "tenant_id = 42", "id > 1000"} {
		if strings.Contains(text, leaked) {
			t.Fatalf("wire payload leaked %q: %s", leaked, text)
		}
	}
	if strings.Count(text, `"partition_count"`) != 1 || !strings.Contains(text, `"partition_count":3`) {
		t.Fatalf("partition_count must be sent only when > 0: %s", text)
	}
}

func TestParsePostgresSchemaSnapshotIncludeIndexPredicatesKeepsRawDefinition(t *testing.T) {
	snapshot, err := ParsePostgresSchemaSnapshot([]byte(rawPartialIndexSnapshot), DbSchemaSnapshotOptions{IncludeIndexPredicates: true})
	if err != nil {
		t.Fatalf("ParsePostgresSchemaSnapshot: %v", err)
	}
	indexes := snapshot.Tables[0].Indexes
	if !strings.HasSuffix(indexes[0].Definition, "WHERE (owner_email = 'alice@example.com'::text)") {
		t.Fatalf("opt-in must keep the raw predicate, got %q", indexes[0].Definition)
	}
	if !strings.HasSuffix(indexes[1].Definition, "WHERE (tenant_id = 42)") {
		t.Fatalf("opt-in must keep the raw definition, got %q", indexes[1].Definition)
	}
	wire, _ := json.Marshal(snapshot)
	if strings.Contains(string(wire), `"predicate"`) {
		t.Fatalf("helper predicate must never be on the wire: %s", wire)
	}
}

func TestParsePostgresSchemaSnapshotDecodeErrors(t *testing.T) {
	for name, raw := range map[string]string{
		"empty":     "  ",
		"malformed": `{"tables":`,
		"no tables": `{"db_name":"x"}`,
		"null":      `null`,
	} {
		t.Run(name, func(t *testing.T) {
			_, err := ParsePostgresSchemaSnapshot([]byte(raw), DbSchemaSnapshotOptions{})
			requireSchemaSnapshotStage(t, err, SchemaSnapshotStageDecode, 0)
		})
	}
}

func TestCollectPostgresSchemaSnapshotWithCallback(t *testing.T) {
	var gotQuery string
	query := func(ctx context.Context, q string) ([]byte, error) {
		gotQuery = q
		if _, ok := ctx.Deadline(); !ok {
			return nil, errors.New("query context must carry a deadline")
		}
		return []byte(rawPartialIndexSnapshot), nil
	}
	snapshot, err := CollectPostgresSchemaSnapshotWith(context.Background(), query, DbSchemaSnapshotOptions{DBName: "meridian"})
	if err != nil {
		t.Fatalf("CollectPostgresSchemaSnapshotWith: %v", err)
	}
	if gotQuery != PostgresSchemaSnapshotSQL {
		t.Fatal("callback did not receive PostgresSchemaSnapshotSQL")
	}
	if snapshot.DBName != "meridian" || len(snapshot.Tables) != 2 {
		t.Fatalf("unexpected snapshot: %+v", snapshot)
	}
	if !strings.HasSuffix(snapshot.Tables[0].Indexes[0].Definition, "WHERE [predicate redacted]") {
		t.Fatalf("callback path must redact predicates: %q", snapshot.Tables[0].Indexes[0].Definition)
	}
}

func TestCollectPostgresSchemaSnapshotWithCallbackErrors(t *testing.T) {
	_, err := CollectPostgresSchemaSnapshotWith(context.Background(), nil, DbSchemaSnapshotOptions{})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageConfig, 0)

	driverErr := errors.New("connection refused")
	_, err = CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		return nil, driverErr
	}, DbSchemaSnapshotOptions{})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageQuery, 0)
	if !errors.Is(err, driverErr) {
		t.Fatalf("query error must wrap the driver error: %v", err)
	}

	_, err = CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		return nil, nil
	}, DbSchemaSnapshotOptions{})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageDecode, 0)

	_, err = CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		panic("driver bug")
	}, DbSchemaSnapshotOptions{})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageQuery, 0)
}

func TestCollectPostgresSchemaSnapshotTimeoutStage(t *testing.T) {
	// Callback that ignores ctx entirely: the hard race must still return.
	start := time.Now()
	_, err := CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		time.Sleep(300 * time.Millisecond)
		return []byte(rawPartialIndexSnapshot), nil
	}, DbSchemaSnapshotOptions{Timeout: time.Millisecond})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageTimeout, 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout error must wrap context.DeadlineExceeded: %v", err)
	}
	if elapsed := time.Since(start); elapsed > 250*time.Millisecond {
		t.Fatalf("callback timeout not enforced; elapsed=%s", elapsed)
	}

	// Context-aware database/sql driver.
	db := openDbSchemaTestDB(&dbSchemaTestConnector{block: true})
	defer db.Close()
	_, err = CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{Timeout: time.Millisecond})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageTimeout, 0)

	// database/sql driver failures are "query", nil handles "config".
	failing := openDbSchemaTestDB(&dbSchemaTestConnector{err: errors.New("driver failure")})
	defer failing.Close()
	_, err = CollectPostgresSchemaSnapshot(context.Background(), failing, DbSchemaSnapshotOptions{})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageQuery, 0)
	_, err = CollectPostgresSchemaSnapshot(context.Background(), nil, DbSchemaSnapshotOptions{})
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageConfig, 0)
}

func TestCollectPostgresSchemaSnapshotDisabledSkipsQuery(t *testing.T) {
	connector := &dbSchemaTestConnector{value: []byte(rawPartialIndexSnapshot)}
	db := openDbSchemaTestDB(connector)
	defer db.Close()

	if _, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{Disabled: true}); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Disabled collect error = %v, want ErrDisabled", err)
	}
	if _, err := CollectPostgresSchemaSnapshot(context.Background(), nil, DbSchemaSnapshotOptions{Disabled: true}); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Disabled collect with nil db error = %v, want ErrDisabled", err)
	}
	called := false
	if _, err := CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		called = true
		return nil, nil
	}, DbSchemaSnapshotOptions{Disabled: true}); !errors.Is(err, ErrDisabled) {
		t.Fatalf("Disabled callback collect error = %v, want ErrDisabled", err)
	}
	if connector.query != "" || called {
		t.Fatal("disabled collection must not run the query")
	}
}

func TestCollectPostgresSchemaSnapshotHonorsOTELSDKDisabled(t *testing.T) {
	t.Setenv("OTEL_SDK_DISABLED", "TRUE")
	called := false
	_, err := CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		called = true
		return []byte(rawPartialIndexSnapshot), nil
	}, DbSchemaSnapshotOptions{})
	if !errors.Is(err, ErrDisabled) || called {
		t.Fatalf("OTEL_SDK_DISABLED collect: err=%v called=%v", err, called)
	}

	t.Setenv("OTEL_SDK_DISABLED", "false")
	if _, err := CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
		return []byte(rawPartialIndexSnapshot), nil
	}, DbSchemaSnapshotOptions{}); err != nil {
		t.Fatalf("OTEL_SDK_DISABLED=false must not disable collection: %v", err)
	}
}

// largeDbSchemaSnapshot builds a snapshot with n tables whose names come from
// name(i), letting tests control payload size and compressibility.
func largeDbSchemaSnapshot(n int, name func(int) string) *DbSchemaSnapshotInput {
	tables := make([]DbTableMeta, n)
	for i := range tables {
		tables[i] = DbTableMeta{
			Schema:  "public",
			Name:    name(i),
			Columns: []DbColumnMeta{{Name: "id", DataType: "bigint", IsPrimaryKey: true}},
		}
	}
	return &DbSchemaSnapshotInput{DBName: "big", DBSystem: "postgresql", Tables: tables}
}

func TestPushDbSchemaSnapshotGzipsAboveTwoMiB(t *testing.T) {
	server, requests, _ := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()

	// Small payloads are sent as plain JSON.
	if _, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture()); err != nil {
		t.Fatalf("small push: %v", err)
	}
	if req := receiveDbSchemaPushRequest(t, requests); req.contentEncoding != "" {
		t.Fatalf("small payload must not be compressed; Content-Encoding=%q", req.contentEncoding)
	}

	// ~5 MiB of highly compressible JSON.
	big := largeDbSchemaSnapshot(30_000, func(i int) string { return fmt.Sprintf("table_%06d_%s", i, strings.Repeat("x", 40)) })
	expected, err := json.Marshal(normalizeDbSchemaSnapshot(big))
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if len(expected) <= MaxDbSchemaSnapshotPayloadBytes || len(expected) > MaxDbSchemaSnapshotDecompressedBytes {
		t.Fatalf("fixture size %d is outside the gzip window", len(expected))
	}
	if _, err := client.PushDbSchemaSnapshot(context.Background(), big); err != nil {
		t.Fatalf("big push: %v", err)
	}
	req := receiveDbSchemaPushRequest(t, requests)
	if req.contentEncoding != "gzip" || req.contentType != "application/json" {
		t.Fatalf("large payload headers: Content-Encoding=%q Content-Type=%q", req.contentEncoding, req.contentType)
	}
	if len(req.body) > MaxDbSchemaSnapshotPayloadBytes {
		t.Fatalf("compressed body is %d bytes, exceeds limit", len(req.body))
	}
	reader, err := gzip.NewReader(bytes.NewReader(req.body))
	if err != nil {
		t.Fatalf("gzip reader: %v", err)
	}
	decompressed, err := io.ReadAll(reader)
	if err != nil {
		t.Fatalf("gunzip: %v", err)
	}
	if !bytes.Equal(decompressed, expected) {
		t.Fatal("decompressed body does not match the JSON snapshot")
	}
}

func TestPushDbSchemaSnapshotFailsLocallyWhenTooLarge(t *testing.T) {
	server, _, calls := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()

	// Raw JSON above 16 MiB.
	huge := largeDbSchemaSnapshot(20_000, func(i int) string { return fmt.Sprintf("t%06d_%s", i, strings.Repeat("y", 900)) })
	_, err := client.PushDbSchemaSnapshot(context.Background(), huge)
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageSize, 0)

	// Under 16 MiB raw but incompressible: gzip output still exceeds 2 MiB.
	random := make([]byte, 128)
	incompressible := largeDbSchemaSnapshot(25_000, func(int) string {
		_, _ = rand.Read(random)
		return base64.RawURLEncoding.EncodeToString(random)
	})
	_, err = client.PushDbSchemaSnapshot(context.Background(), incompressible)
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageSize, 0)
	if !strings.Contains(err.Error(), "gzip") {
		t.Fatalf("size error should mention compression: %v", err)
	}

	if calls.Load() != 0 {
		t.Fatalf("oversized snapshots must not reach the network; calls=%d", calls.Load())
	}
}

func TestPushDbSchemaSnapshotHTTPErrorStages(t *testing.T) {
	for _, tc := range []struct {
		status int
		stage  string
	}{
		{http.StatusRequestEntityTooLarge, SchemaSnapshotStageSize},
		{http.StatusUnauthorized, SchemaSnapshotStageHTTP},
		{http.StatusInternalServerError, SchemaSnapshotStageHTTP},
	} {
		t.Run(fmt.Sprint(tc.status), func(t *testing.T) {
			server, _, _ := dbSchemaPushRecorder(t, tc.status, `{"error":"nope"}`)
			client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
			defer func() { _ = client.Close(context.Background()) }()
			_, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
			requireSchemaSnapshotStage(t, err, tc.stage, tc.status)
			if !strings.Contains(err.Error(), "nope") {
				t.Fatalf("error should include the server message: %v", err)
			}
		})
	}
}

func TestPushDbSchemaSnapshotNetworkAndAckStages(t *testing.T) {
	server, _, _ := dbSchemaPushRecorder(t, http.StatusOK, `{"status":"ok"}`)
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()
	_, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageAck, 0)

	garbage, _, _ := dbSchemaPushRecorder(t, http.StatusOK, `not json`)
	client2 := newTestClient(t, garbage.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client2.Close(context.Background()) }()
	_, err = client2.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageAck, 0)

	closed := httptest.NewServer(http.NotFoundHandler())
	closedURL := closed.URL
	closed.Close()
	client3 := newTestClient(t, closedURL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client3.Close(context.Background()) }()
	_, err = client3.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageNetwork, 0)
}

func TestPushDbSchemaSnapshotTimeoutStage(t *testing.T) {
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
	_, err := client.PushDbSchemaSnapshot(ctx, dbSchemaSnapshotFixture())
	requireSchemaSnapshotStage(t, err, SchemaSnapshotStageTimeout, 0)
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("timeout must wrap context.DeadlineExceeded: %v", err)
	}
}

func TestPushDbSchemaSnapshotAckOptionalFields(t *testing.T) {
	legacy, _, _ := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, legacy.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()
	ack, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
	if err != nil {
		t.Fatalf("legacy ack: %v", err)
	}
	if ack.Changed != nil || ack.DashboardURL != "" || ack.PayloadBytes != 0 {
		t.Fatalf("legacy ack must leave optional fields unset: %+v", ack)
	}

	extended := strings.TrimSuffix(dbSchemaPushAck(), "}") +
		`,"changed":false,"environment":"production","payload_bytes":1234,"max_payload_bytes":2097152,` +
		`"max_decompressed_bytes":16777216,"dashboard_path":"/db-map","dashboard_url":"https://zenith.example.com/db-map"}`
	modern, _, _ := dbSchemaPushRecorder(t, http.StatusOK, extended)
	client2 := newTestClient(t, modern.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client2.Close(context.Background()) }()
	ack, err = client2.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture())
	if err != nil {
		t.Fatalf("extended ack: %v", err)
	}
	if ack.Changed == nil || *ack.Changed {
		t.Fatalf("changed=false must be distinguishable from absent: %+v", ack.Changed)
	}
	if ack.Environment != "production" || ack.PayloadBytes != 1234 || ack.MaxPayloadBytes != MaxDbSchemaSnapshotPayloadBytes ||
		ack.MaxDecompressedBytes != MaxDbSchemaSnapshotDecompressedBytes || ack.DashboardPath != "/db-map" ||
		ack.DashboardURL != "https://zenith.example.com/db-map" {
		t.Fatalf("extended ack fields not decoded: %+v", ack)
	}
}

func TestPushDbSchemaSnapshotPartitionCountOmitEmpty(t *testing.T) {
	server, requests, _ := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()

	plain := dbSchemaSnapshotFixture()
	if _, err := client.PushDbSchemaSnapshot(context.Background(), plain); err != nil {
		t.Fatalf("push: %v", err)
	}
	if req := receiveDbSchemaPushRequest(t, requests); bytes.Contains(req.body, []byte("partition_count")) {
		t.Fatalf("partition_count must be omitted when zero: %s", req.body)
	}

	partitioned := dbSchemaSnapshotFixture()
	partitioned.Tables[0].PartitionCount = 12
	if _, err := client.PushDbSchemaSnapshot(context.Background(), partitioned); err != nil {
		t.Fatalf("push: %v", err)
	}
	if req := receiveDbSchemaPushRequest(t, requests); !bytes.Contains(req.body, []byte(`"partition_count":12`)) {
		t.Fatalf("partition_count must be sent when > 0: %s", req.body)
	}
}

func TestPushDbSchemaSnapshotFillsEnvironmentAndReleaseFromConfig(t *testing.T) {
	server, requests, _ := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) {
		cfg.OTLPKey = "zn_ai_server"
		cfg.Environment = "production"
		cfg.Release = "abc123"
	})
	defer func() { _ = client.Close(context.Background()) }()

	snapshot := dbSchemaSnapshotFixture()
	snapshot.Environment = ""
	snapshot.Release = "  "
	if _, err := client.PushDbSchemaSnapshot(context.Background(), snapshot); err != nil {
		t.Fatalf("PushDbSchemaSnapshot: %v", err)
	}
	var body map[string]any
	if err := json.Unmarshal(receiveDbSchemaPushRequest(t, requests).body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["environment"] != "production" || body["release"] != "abc123" {
		t.Fatalf("environment/release not filled from Config: %v / %v", body["environment"], body["release"])
	}
	if snapshot.Environment != "" || snapshot.Release != "  " {
		t.Fatalf("caller snapshot was modified: %+v", snapshot)
	}

	explicit := dbSchemaSnapshotFixture()
	if _, err := client.PushDbSchemaSnapshot(context.Background(), explicit); err != nil {
		t.Fatalf("PushDbSchemaSnapshot: %v", err)
	}
	if err := json.Unmarshal(receiveDbSchemaPushRequest(t, requests).body, &body); err != nil {
		t.Fatalf("decode body: %v", err)
	}
	if body["environment"] != "test" || body["release"] != "1.2.3" {
		t.Fatalf("explicit environment/release must win: %v / %v", body["environment"], body["release"])
	}
}

func TestPushDbSchemaSnapshotHonorsOTELSDKDisabledSetAfterNewClient(t *testing.T) {
	server, _, calls := dbSchemaPushRecorder(t, http.StatusOK, dbSchemaPushAck())
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()

	t.Setenv("OTEL_SDK_DISABLED", "true")
	if _, err := client.PushDbSchemaSnapshot(context.Background(), dbSchemaSnapshotFixture()); !errors.Is(err, ErrDisabled) {
		t.Fatalf("expected ErrDisabled, got %v", err)
	}
	if got := calls.Load(); got != 0 {
		t.Fatalf("disabled push made %d requests", got)
	}
}

// rawCatalogSignalsSnapshot mirrors the catalog query output with the
// instance, RLS, TimescaleDB, comment and LEAKPROOF fields.
const rawCatalogSignalsSnapshot = `{"stats_reset_ms":1764000000000,"in_recovery":true,"tables":[{
	"schema":"app","name":"device_command","row_estimate":10,"dead_tuples":0,"table_bytes":1,"index_bytes":1,
	"seq_scan":19457,"idx_scan":0,"n_tup_ins":0,"n_tup_upd":0,"n_tup_del":0,"partition_count":0,
	"is_hypertable":false,"is_partitioned":false,"rls_enabled":false,"rls_forced":true,
	"columns":[
		{"name":"id","data_type":"bigint","nullable":false,"has_default":true,"is_primary_key":true},
		{"name":"unit_label","data_type":"text","nullable":true,"has_default":false,"is_primary_key":false,"comment":"  Snapshot histórico: etiqueta  "}
	],
	"constraints":[],
	"indexes":[
		{"name":"device_command_key_part_idx","columns":[],"is_unique":false,"is_primary":false,"is_valid":true,"idx_scan":0,"index_bytes":8192,
		 "definition":"CREATE INDEX device_command_key_part_idx ON app.device_command USING btree (split_part(device_key, '-'::text, 1))",
		 "predicate":null,"has_expressions":true,"non_leakproof_functions":["split_part","->> (jsonb_object_field_text)","split_part"," "]},
		{"name":"device_command_pkey","columns":["id"],"is_unique":true,"is_primary":true,"is_valid":true,"idx_scan":5,"index_bytes":8192,
		 "definition":"CREATE UNIQUE INDEX device_command_pkey ON app.device_command USING btree (id)","predicate":null,
		 "has_expressions":false,"non_leakproof_functions":[]}
	]
},{
	"schema":"metrics","name":"readings","row_estimate":0,"dead_tuples":0,"table_bytes":0,"index_bytes":0,
	"seq_scan":0,"idx_scan":0,"n_tup_ins":0,"n_tup_upd":0,"n_tup_del":0,"partition_count":800,
	"is_hypertable":true,"is_partitioned":false,"rls_enabled":false,"rls_forced":false,
	"columns":[],"constraints":[],"indexes":[]
}]}`

func TestParsePostgresSchemaSnapshotCarriesCatalogSignals(t *testing.T) {
	snapshot, err := ParsePostgresSchemaSnapshot([]byte(rawCatalogSignalsSnapshot), DbSchemaSnapshotOptions{InstanceID: "  replica-1 "})
	if err != nil {
		t.Fatalf("ParsePostgresSchemaSnapshot: %v", err)
	}
	if snapshot.StatsResetMS != 1764000000000 || snapshot.InRecovery == nil || !*snapshot.InRecovery {
		t.Fatalf("stats_reset_ms / in_recovery not parsed: %+v", snapshot)
	}
	if snapshot.InstanceID != "replica-1" {
		t.Fatalf("InstanceID option not applied: %q", snapshot.InstanceID)
	}
	commands := snapshot.Tables[0]
	if !commands.RLSForced || !commands.RLSEnabled {
		t.Fatalf("FORCE RLS implies RLS enabled: %+v", commands)
	}
	if got := commands.Columns[1].Comment; got != "Snapshot histórico: etiqueta" {
		t.Fatalf("comment not trimmed: %q", got)
	}
	leaky := commands.Indexes[0]
	if !leaky.HasExpressions || strings.Join(leaky.NonLeakproofFunctions, "|") != "->> (jsonb_object_field_text)|split_part" {
		t.Fatalf("non-LEAKPROOF functions not normalized: %+v", leaky)
	}
	if !snapshot.Tables[1].IsHypertable || snapshot.Tables[1].PartitionCount != 800 {
		t.Fatalf("hypertable flags not parsed: %+v", snapshot.Tables[1])
	}

	wire, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	text := string(wire)
	for _, want := range []string{`"instance_id":"replica-1"`, `"in_recovery":true`, `"stats_reset_ms":1764000000000`, `"rls_forced":true`, `"is_hypertable":true`, `"has_expressions":true`} {
		if !strings.Contains(text, want) {
			t.Fatalf("wire payload is missing %s: %s", want, text)
		}
	}
	// Defaults stay off the wire so plain schemas are accepted by older servers.
	var decoded struct {
		Tables []map[string]json.RawMessage `json:"tables"`
	}
	if err := json.Unmarshal(wire, &decoded); err != nil {
		t.Fatalf("decode wire: %v", err)
	}
	for _, key := range []string{"is_partitioned", "is_hypertable"} {
		if _, ok := decoded.Tables[0][key]; ok {
			t.Fatalf("false %s must be omitted: %s", key, text)
		}
	}
	if strings.Count(text, `"non_leakproof_functions"`) != 1 || strings.Count(text, `"comment"`) != 1 {
		t.Fatalf("empty function lists and comments must be omitted: %s", text)
	}
}

func TestNormalizeDbSchemaSnapshotCapsCommentsAndFunctionLabels(t *testing.T) {
	snapshot := dbSchemaSnapshotFixture()
	snapshot.Tables[0].Columns[0].Comment = strings.Repeat("é", 400)
	labels := make([]string, 0, 20)
	for i := 19; i >= 0; i-- {
		labels = append(labels, fmt.Sprintf("fn_%02d", i))
	}
	snapshot.Tables[0].Indexes[0].NonLeakproofFunctions = labels
	snapshot.StatsResetMS = -5
	out := normalizeDbSchemaSnapshot(snapshot)
	comment := out.Tables[0].Columns[0].Comment
	if len(comment) > maxDbColumnCommentBytes || !utf8.ValidString(comment) {
		t.Fatalf("comment must be capped on a rune boundary: %d bytes, valid=%v", len(comment), utf8.ValidString(comment))
	}
	functions := out.Tables[0].Indexes[0].NonLeakproofFunctions
	if len(functions) != maxDbNonLeakproofFunctions || functions[0] != "fn_00" {
		t.Fatalf("function labels must be sorted and capped: %v", functions)
	}
	if out.StatsResetMS != 0 {
		t.Fatalf("negative stats_reset_ms must clamp to 0: %d", out.StatsResetMS)
	}
}

func TestPushDbSchemaSnapshotSendsInstanceIDAndDecodesAck(t *testing.T) {
	ack := strings.TrimSuffix(dbSchemaPushAck(), "}") + `,"instance_id":"replica-1"}`
	server, requests, _ := dbSchemaPushRecorder(t, http.StatusOK, ack)
	client := newTestClient(t, server.URL, func(cfg *Config) { cfg.OTLPKey = "zn_ai_server" })
	defer func() { _ = client.Close(context.Background()) }()
	snapshot := dbSchemaSnapshotFixture()
	snapshot.InstanceID = "replica-1"
	got, err := client.PushDbSchemaSnapshot(context.Background(), snapshot)
	if err != nil {
		t.Fatalf("PushDbSchemaSnapshot: %v", err)
	}
	if got.InstanceID != "replica-1" {
		t.Fatalf("ack instance_id not decoded: %+v", got)
	}
	if req := receiveDbSchemaPushRequest(t, requests); !bytes.Contains(req.body, []byte(`"instance_id":"replica-1"`)) {
		t.Fatalf("instance_id must be sent: %s", req.body)
	}
	plain := dbSchemaSnapshotFixture()
	if _, err := client.PushDbSchemaSnapshot(context.Background(), plain); err != nil {
		t.Fatalf("PushDbSchemaSnapshot: %v", err)
	}
	if req := receiveDbSchemaPushRequest(t, requests); bytes.Contains(req.body, []byte("instance_id")) || bytes.Contains(req.body, []byte("in_recovery")) {
		t.Fatalf("unset instance fields must be omitted: %s", req.body)
	}
}

// timescaleSnapshot is a catalog query result with the probe gate set to
// readable: "conditions" has chunks (already a hypertable), "metrics" is an
// empty hypertable pg_catalog cannot recognize, "users" is a plain table.
func timescaleSnapshot(readable bool) []byte {
	return []byte(fmt.Sprintf(`{"timescaledb_hypertables_readable": %t, "tables": [
		{"schema": "public", "name": "conditions", "is_hypertable": true, "partition_count": 3, "columns": [{"name": "time", "data_type": "timestamptz"}]},
		{"schema": "telemetry", "name": "metrics", "columns": [{"name": "time", "data_type": "timestamptz"}]},
		{"schema": "public", "name": "users", "columns": [{"name": "id", "data_type": "bigint", "is_primary_key": true}]}
	]}`, readable))
}

func hypertableFlags(snapshot *DbSchemaSnapshotInput) map[string]bool {
	flags := map[string]bool{}
	for _, table := range snapshot.Tables {
		flags[table.Schema+"."+table.Name] = table.IsHypertable
	}
	return flags
}

func TestCollectPostgresSchemaSnapshotFlagsEmptyHypertablesFromTimescaleDB(t *testing.T) {
	var queries []string
	query := func(ctx context.Context, q string) ([]byte, error) {
		queries = append(queries, q)
		if q == timescaleDBHypertablesSQL {
			return []byte(`[{"schema": "public", "name": "conditions"}, {"schema": "telemetry", "name": "metrics"}, {"schema": "other", "name": "users"}]`), nil
		}
		return timescaleSnapshot(true), nil
	}
	snapshot, err := CollectPostgresSchemaSnapshotWith(context.Background(), query, DbSchemaSnapshotOptions{})
	if err != nil {
		t.Fatalf("CollectPostgresSchemaSnapshotWith: %v", err)
	}
	if len(queries) != 2 || queries[0] != PostgresSchemaSnapshotSQL || queries[1] != timescaleDBHypertablesSQL {
		t.Fatalf("unexpected queries: %d", len(queries))
	}
	want := map[string]bool{"public.conditions": true, "telemetry.metrics": true, "public.users": false}
	if got := hypertableFlags(snapshot); fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("hypertable flags = %v, want %v", got, want)
	}
	body, err := json.Marshal(snapshot)
	if err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(body, []byte("timescaledb_hypertables_readable")) {
		t.Fatalf("the helper flag must never reach the wire: %s", body)
	}
}

func TestCollectPostgresSchemaSnapshotSkipsTheHypertableProbeUnlessNeeded(t *testing.T) {
	for name, raw := range map[string][]byte{
		// Plain PostgreSQL (or an older catalog query): no extra query at all.
		"not readable": timescaleSnapshot(false),
		"no flag":      []byte(rawPartialIndexSnapshot),
		"no tables":    []byte(`{"timescaledb_hypertables_readable": true, "tables": []}`),
		"all flagged":  []byte(`{"timescaledb_hypertables_readable": true, "tables": [{"schema": "public", "name": "conditions", "is_hypertable": true}]}`),
	} {
		calls := 0
		_, err := CollectPostgresSchemaSnapshotWith(context.Background(), func(context.Context, string) ([]byte, error) {
			calls++
			return raw, nil
		}, DbSchemaSnapshotOptions{})
		if err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		if calls != 1 {
			t.Fatalf("%s: %d queries, want only the catalog query", name, calls)
		}
	}
}

func TestCollectPostgresSchemaSnapshotIgnoresEveryHypertableProbeFailure(t *testing.T) {
	probes := map[string]func(ctx context.Context) ([]byte, error){
		"relation error": func(context.Context) ([]byte, error) {
			return nil, errors.New(`ERROR: permission denied for view hypertables (SQLSTATE 42501)`)
		},
		"panic":        func(context.Context) ([]byte, error) { panic("driver bug") },
		"nil":          func(context.Context) ([]byte, error) { return nil, nil },
		"not a list":   func(context.Context) ([]byte, error) { return timescaleSnapshot(true), nil },
		"malformed":    func(context.Context) ([]byte, error) { return []byte(`[{"schema": 1}`), nil },
		"ignores ctx":  func(context.Context) ([]byte, error) { time.Sleep(400 * time.Millisecond); return []byte(`[]`), nil },
		"honours ctx":  func(ctx context.Context) ([]byte, error) { <-ctx.Done(); return nil, ctx.Err() },
		"empty result": func(context.Context) ([]byte, error) { return []byte(`[]`), nil },
	}
	for name, probe := range probes {
		start := time.Now()
		snapshot, err := CollectPostgresSchemaSnapshotWith(context.Background(), func(ctx context.Context, q string) ([]byte, error) {
			if q == timescaleDBHypertablesSQL {
				return probe(ctx)
			}
			return timescaleSnapshot(true), nil
		}, DbSchemaSnapshotOptions{Timeout: 150 * time.Millisecond})
		if err != nil {
			t.Fatalf("%s: a failing probe must never fail the snapshot: %v", name, err)
		}
		want := map[string]bool{"public.conditions": true, "telemetry.metrics": false, "public.users": false}
		if got := hypertableFlags(snapshot); fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("%s: hypertable flags = %v, want %v", name, got, want)
		}
		if elapsed := time.Since(start); elapsed > 350*time.Millisecond {
			t.Fatalf("%s: the probe must share the collection timeout; elapsed=%s", name, elapsed)
		}
	}

	// database/sql test driver: it answers every query with the catalog JSON.
	db := openDbSchemaTestDB(&dbSchemaTestConnector{value: string(timescaleSnapshot(true))})
	defer db.Close()
	snapshot, err := CollectPostgresSchemaSnapshot(context.Background(), db, DbSchemaSnapshotOptions{})
	if err != nil {
		t.Fatalf("CollectPostgresSchemaSnapshot: %v", err)
	}
	if hypertableFlags(snapshot)["telemetry.metrics"] {
		t.Fatal("an unrecognized probe answer must leave the snapshot unchanged")
	}
}

func TestParsePostgresSchemaSnapshotNeverProbesOrSendsTheHelperFlag(t *testing.T) {
	snapshot, err := ParsePostgresSchemaSnapshot(timescaleSnapshot(true), DbSchemaSnapshotOptions{})
	if err != nil {
		t.Fatalf("ParsePostgresSchemaSnapshot: %v", err)
	}
	if hypertableFlags(snapshot)["telemetry.metrics"] {
		t.Fatal("ParsePostgresSchemaSnapshot runs no query, so empty hypertables stay unflagged")
	}
}
