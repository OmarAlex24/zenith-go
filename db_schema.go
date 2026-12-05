package zenith

import (
	"bytes"
	"compress/gzip"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultDbSchemaSnapshotTimeout = 8 * time.Second
	minDbSchemaSnapshotTimeout     = 100 * time.Millisecond
	maxDbSchemaSnapshotTimeout     = 10 * time.Second

	// MaxDbSchemaSnapshotPayloadBytes is the largest request body accepted by
	// POST /api/db/schema-snapshot (2 MiB). Encoded JSON at or below this size
	// is sent uncompressed; larger JSON is gzip-compressed and must still fit.
	MaxDbSchemaSnapshotPayloadBytes = 2_097_152
	// MaxDbSchemaSnapshotDecompressedBytes is the largest uncompressed JSON
	// snapshot the SDK will send (16 MiB), matching the server's gzip
	// decompression ceiling.
	MaxDbSchemaSnapshotDecompressedBytes = 16_777_216

	redactedIndexPredicate = "[predicate redacted]"

	// maxDbColumnCommentBytes caps a column comment (COMMENT ON COLUMN) on the
	// wire; the server truncates to the same size.
	maxDbColumnCommentBytes = 512
	// maxDbNonLeakproofFunctions caps DbIndexMeta.NonLeakproofFunctions.
	maxDbNonLeakproofFunctions = 16
)

// ErrDisabled is returned when schema snapshot work is switched off:
// collection (package-level, so it cannot see a Client) returns it for
// DbSchemaSnapshotOptions.Disabled or OTEL_SDK_DISABLED=true; Client.
// PushDbSchemaSnapshot returns it for Config.Disabled or OTEL_SDK_DISABLED=true.
// To gate both steps with one switch, set DbSchemaSnapshotOptions.Disabled from
// the same flag you pass as Config.Disabled.
var ErrDisabled = errors.New("zenith: disabled")

// Schema snapshot failure stages reported by SchemaSnapshotError.Stage.
const (
	// SchemaSnapshotStageConfig: missing handle, OTLPKey, endpoint, or input.
	SchemaSnapshotStageConfig = "config"
	// SchemaSnapshotStageQuery: the catalog query failed in the driver.
	SchemaSnapshotStageQuery = "query"
	// SchemaSnapshotStageTimeout: the collection or upload deadline elapsed or
	// ctx was canceled. Err wraps context.DeadlineExceeded/context.Canceled.
	SchemaSnapshotStageTimeout = "timeout"
	// SchemaSnapshotStageDecode: the query result was NULL, empty, or not a
	// valid snapshot JSON document.
	SchemaSnapshotStageDecode = "decode"
	// SchemaSnapshotStageEncode: JSON marshaling or gzip compression failed.
	SchemaSnapshotStageEncode = "encode"
	// SchemaSnapshotStageSize: the payload exceeds the local size limits (no
	// request is made) or the server answered HTTP 413 (StatusCode is set).
	SchemaSnapshotStageSize = "size"
	// SchemaSnapshotStageNetwork: the HTTP request failed before a response.
	SchemaSnapshotStageNetwork = "network"
	// SchemaSnapshotStageHTTP: the server answered a non-2xx status other than
	// 413, for example 401 for a wrong OTLPKey. StatusCode is set.
	SchemaSnapshotStageHTTP = "http"
	// SchemaSnapshotStageAck: the 2xx response body was not a valid ack.
	SchemaSnapshotStageAck = "ack"
)

// SchemaSnapshotError describes a schema snapshot collection or upload
// failure. Use errors.As to inspect Stage and StatusCode instead of matching
// on error text:
//
//	var snapErr *zenith.SchemaSnapshotError
//	if errors.As(err, &snapErr) && snapErr.Stage == zenith.SchemaSnapshotStageHTTP && snapErr.StatusCode == 401 {
//		// wrong OTLPKey
//	}
type SchemaSnapshotError struct {
	// Stage is one of the SchemaSnapshotStage* constants.
	Stage string
	// StatusCode is the HTTP status for the "http" stage and for server-side
	// "size" (413) failures; zero otherwise.
	StatusCode int
	// Err is the underlying cause.
	Err error
}

func (e *SchemaSnapshotError) Error() string {
	if e == nil {
		return "<nil>"
	}
	message := "unknown error"
	if e.Err != nil {
		message = e.Err.Error()
	}
	if e.StatusCode != 0 {
		return fmt.Sprintf("zenith: schema snapshot %s error (HTTP %d): %s", e.Stage, e.StatusCode, message)
	}
	return fmt.Sprintf("zenith: schema snapshot %s error: %s", e.Stage, message)
}

func (e *SchemaSnapshotError) Unwrap() error {
	if e == nil {
		return nil
	}
	return e.Err
}

func schemaSnapshotError(stage string, statusCode int, err error) *SchemaSnapshotError {
	return &SchemaSnapshotError{Stage: stage, StatusCode: statusCode, Err: err}
}

// DbColumnMeta matches the Phase 8 database schema wire contract.
type DbColumnMeta struct {
	Name         string `json:"name"`
	DataType     string `json:"data_type"`
	Nullable     bool   `json:"nullable"`
	HasDefault   bool   `json:"has_default"`
	IsPrimaryKey bool   `json:"is_primary_key"`
	// Comment is the COMMENT ON COLUMN text (trimmed, at most 512 bytes). A
	// comment starting with "Snapshot histórico:" / "Historical snapshot:"
	// marks an intentional copy, which the Database Map never reports as
	// suspected column duplication. Sent only when non-empty.
	Comment string `json:"comment,omitempty"`
}

// DbConstraintMeta matches the Phase 8 database schema wire contract.
type DbConstraintMeta struct {
	Name       string   `json:"name"`
	Kind       string   `json:"kind"`
	Columns    []string `json:"columns"`
	RefSchema  string   `json:"ref_schema,omitempty"`
	RefTable   string   `json:"ref_table,omitempty"`
	RefColumns []string `json:"ref_columns"`
}

// DbIndexMeta matches the Phase 8 database schema wire contract.
//
// When produced by ParsePostgresSchemaSnapshot, Definition has partial-index
// WHERE predicates replaced by "[predicate redacted]" (or is omitted when the
// predicate cannot be located) unless IncludeIndexPredicates is set.
type DbIndexMeta struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	IsUnique   bool     `json:"is_unique"`
	IsPrimary  bool     `json:"is_primary"`
	IsValid    bool     `json:"is_valid"`
	IdxScan    int64    `json:"idx_scan"`
	IndexBytes int64    `json:"index_bytes"`
	Definition string   `json:"definition,omitempty"`
	// HasExpressions is true for expression indexes (pg_index.indexprs).
	HasExpressions bool `json:"has_expressions,omitempty"`
	// NonLeakproofFunctions lists the functions and operators of the index
	// expressions that are not LEAKPROOF (e.g. "split_part",
	// "->> (jsonb_object_field_text)"), sorted, at most 16. Under row-level
	// security PostgreSQL cannot use such an index for application roles.
	NonLeakproofFunctions []string `json:"non_leakproof_functions,omitempty"`
}

// DbTableMeta matches the Phase 8 database schema wire contract.
type DbTableMeta struct {
	Schema           string `json:"schema"`
	Name             string `json:"name"`
	RowEstimate      int64  `json:"row_estimate"`
	DeadTuples       int64  `json:"dead_tuples"`
	TableBytes       int64  `json:"table_bytes"`
	IndexBytes       int64  `json:"index_bytes"`
	SeqScan          int64  `json:"seq_scan"`
	IdxScan          int64  `json:"idx_scan"`
	NTupIns          int64  `json:"n_tup_ins"`
	NTupUpd          int64  `json:"n_tup_upd"`
	NTupDel          int64  `json:"n_tup_del"`
	LastAutovacuumMS int64  `json:"last_autovacuum_ms,omitempty"`
	// PartitionCount is the number of descendant relations (native partitions
	// at any depth, inheritance children, TimescaleDB chunks) whose statistics
	// were rolled into this table. It is only sent when greater than zero so
	// plain schemas stay compatible with servers that predate the field.
	PartitionCount int64 `json:"partition_count,omitempty"`
	// IsHypertable marks a TimescaleDB hypertable (detected from pg_catalog:
	// chunks in a _timescaledb* schema, or the legacy ts_insert_blocker
	// trigger; the Collect helpers also read timescaledb_information.hypertables
	// so empty hypertables of TimescaleDB 2.32+ are flagged too). Hypertables
	// never get missing_primary_key, and their zero-scan indexes stay
	// advisory. The flags below are only sent when true.
	IsHypertable bool `json:"is_hypertable,omitempty"`
	// IsPartitioned marks a declaratively partitioned table (relkind 'p').
	IsPartitioned bool `json:"is_partitioned,omitempty"`
	// RLSEnabled / RLSForced mirror relrowsecurity / relforcerowsecurity.
	RLSEnabled  bool               `json:"rls_enabled,omitempty"`
	RLSForced   bool               `json:"rls_forced,omitempty"`
	Columns     []DbColumnMeta     `json:"columns"`
	Constraints []DbConstraintMeta `json:"constraints"`
	Indexes     []DbIndexMeta      `json:"indexes"`
}

// DbSchemaSnapshotInput is the payload accepted by POST /api/db/schema-snapshot.
type DbSchemaSnapshotInput struct {
	DBName       string `json:"db_name,omitempty"`
	DBSystem     string `json:"db_system,omitempty"`
	Environment  string `json:"environment,omitempty"`
	Release      string `json:"release,omitempty"`
	CapturedAtMS int64  `json:"captured_at_ms,omitempty"`
	// StatsResetMS is pg_stat_database.stats_reset of the instance the
	// statistics were read from (Unix ms; 0 = never reset / unknown). The
	// Database Map keeps unused_index advisory while it is unknown or recent.
	StatsResetMS int64 `json:"stats_reset_ms,omitempty"`
	// InRecovery is pg_is_in_recovery() of that instance (true = replica).
	InRecovery *bool `json:"in_recovery,omitempty"`
	// InstanceID names the database instance (e.g. "primary", "replica-1").
	// Each instance is stored separately and the map sums their scans, so an
	// index used only on a replica is never reported unused. Empty: the
	// server uses "replica" when InRecovery is true, else "primary".
	InstanceID string        `json:"instance_id,omitempty"`
	Tables     []DbTableMeta `json:"tables"`
}

// DbSchemaSnapshotOptions configures CollectPostgresSchemaSnapshot,
// CollectPostgresSchemaSnapshotWith, and ParsePostgresSchemaSnapshot.
type DbSchemaSnapshotOptions struct {
	DBName       string
	Environment  string
	Release      string
	CapturedAtMS int64
	// InstanceID overrides the snapshot's database instance (see
	// DbSchemaSnapshotInput.InstanceID). Set it when several replicas push.
	InstanceID string
	// Timeout bounds the catalog query. Zero uses 8 seconds; values are
	// clamped to [100ms, 10s].
	Timeout time.Duration
	// Disabled makes collection return ErrDisabled without running the query,
	// for example in local development or CI.
	Disabled bool
	// IncludeIndexPredicates keeps the raw pg_get_indexdef output for partial
	// indexes. By default the WHERE predicate is replaced with
	// "[predicate redacted]" because it may contain literals such as IDs or
	// email addresses.
	IncludeIndexPredicates bool
}

// DbSchemaSnapshotAck is returned by POST /api/db/schema-snapshot.
//
// Fields after RetainedSnapshots are optional: servers that predate them omit
// them, leaving the zero value (Changed is nil when absent).
type DbSchemaSnapshotAck struct {
	Status            string `json:"status"`
	ProjectID         string `json:"project_id"`
	SnapshotID        string `json:"snapshot_id"`
	DBName            string `json:"db_name"`
	DBSystem          string `json:"db_system"`
	CapturedAtMS      int64  `json:"captured_at_ms"`
	SchemaHash        string `json:"schema_hash"`
	TableCount        int    `json:"table_count"`
	RetainedSnapshots int    `json:"retained_snapshots"`

	// Changed reports whether the schema hash differs from the previous
	// snapshot. Nil when the server did not report it.
	Changed              *bool  `json:"changed,omitempty"`
	Environment          string `json:"environment,omitempty"`
	PayloadBytes         int64  `json:"payload_bytes,omitempty"`
	MaxPayloadBytes      int64  `json:"max_payload_bytes,omitempty"`
	MaxDecompressedBytes int64  `json:"max_decompressed_bytes,omitempty"`
	DashboardPath        string `json:"dashboard_path,omitempty"`
	DashboardURL         string `json:"dashboard_url,omitempty"`
	// InstanceID is the database instance the snapshot was stored under.
	InstanceID string `json:"instance_id,omitempty"`
}

// SchemaQueryFunc runs query (PostgresSchemaSnapshotSQL) and returns the
// single "snapshot" JSON column of the single result row. It lets drivers
// other than database/sql (for example pgx/pgxpool) feed
// CollectPostgresSchemaSnapshotWith without an adapter:
//
//	query := func(ctx context.Context, q string) ([]byte, error) {
//		var b []byte
//		err := pool.QueryRow(ctx, q).Scan(&b)
//		return b, err
//	}
//	snapshot, err := zenith.CollectPostgresSchemaSnapshotWith(ctx, query, zenith.DbSchemaSnapshotOptions{})
type SchemaQueryFunc func(ctx context.Context, query string) ([]byte, error)

// otelSDKDisabled reports whether OTEL_SDK_DISABLED is "true"
// (case-insensitive), per the OpenTelemetry SDK environment specification.
func otelSDKDisabled() bool {
	return strings.EqualFold(strings.TrimSpace(os.Getenv("OTEL_SDK_DISABLED")), "true")
}

func clampDbSchemaSnapshotTimeout(timeout time.Duration) time.Duration {
	if timeout == 0 {
		return defaultDbSchemaSnapshotTimeout
	}
	if timeout < minDbSchemaSnapshotTimeout {
		return minDbSchemaSnapshotTimeout
	}
	if timeout > maxDbSchemaSnapshotTimeout {
		return maxDbSchemaSnapshotTimeout
	}
	return timeout
}

func dbSchemaSnapshotContext(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if deadline, ok := ctx.Deadline(); ok && time.Until(deadline) <= timeout {
		return ctx, func() {}
	}
	return context.WithTimeout(ctx, timeout)
}

func dbSchemaJSONBytes(raw any) ([]byte, error) {
	switch value := raw.(type) {
	case nil:
		return nil, errors.New("schema snapshot column was NULL")
	case json.RawMessage:
		if len(bytes.TrimSpace(value)) == 0 {
			return nil, errors.New("schema snapshot column was empty")
		}
		return value, nil
	case []byte:
		if len(bytes.TrimSpace(value)) == 0 {
			return nil, errors.New("schema snapshot column was empty")
		}
		return value, nil
	case string:
		if strings.TrimSpace(value) == "" {
			return nil, errors.New("schema snapshot column was empty")
		}
		return []byte(value), nil
	default:
		return nil, fmt.Errorf("unsupported schema snapshot column type %T", raw)
	}
}

// CollectPostgresSchemaSnapshot collects PostgreSQL catalog metadata using a
// database/sql handle. It is a convenience wrapper around
// CollectPostgresSchemaSnapshotWith; pgx/pgxpool users can pass a
// SchemaQueryFunc to that function instead of opening a database/sql adapter.
//
// The query is metadata-only and bounded to opts.Timeout (at most ten
// seconds). Errors are *SchemaSnapshotError values (or ErrDisabled); the
// function never panics for nil handles, malformed driver values, or
// cancellation.
func CollectPostgresSchemaSnapshot(ctx context.Context, db *sql.DB, opts DbSchemaSnapshotOptions) (*DbSchemaSnapshotInput, error) {
	if opts.Disabled || otelSDKDisabled() {
		return nil, ErrDisabled
	}
	if db == nil {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, errors.New("db is required for schema snapshot collection"))
	}
	return collectPostgresSchemaSnapshot(ctx, opts, func(queryCtx context.Context, query string) (any, error) {
		var raw any
		err := db.QueryRowContext(queryCtx, query).Scan(&raw)
		return raw, err
	})
}

// CollectPostgresSchemaSnapshotWith collects PostgreSQL catalog metadata by
// running PostgresSchemaSnapshotSQL through query, then parses it with
// ParsePostgresSchemaSnapshot. With pgxpool:
//
//	snapshot, err := zenith.CollectPostgresSchemaSnapshotWith(ctx,
//		func(ctx context.Context, q string) ([]byte, error) {
//			var b []byte
//			err := pool.QueryRow(ctx, q).Scan(&b)
//			return b, err
//		},
//		zenith.DbSchemaSnapshotOptions{Environment: "production"},
//	)
//
// Timeouts: the call always returns within opts.Timeout (clamped to at most
// ten seconds) with a "timeout" stage error. With ctx-aware drivers such as
// pgx, cancellation also reaches PostgreSQL and stops the query server-side.
// Drivers that ignore ctx keep the query running on the server until it
// finishes; for those, run the query inside a read-only transaction that first
// executes SET LOCAL statement_timeout (and lock_timeout, because
// pg_relation_size briefly locks each relation) so PostgreSQL enforces the
// bound itself:
//
//	func(ctx context.Context, q string) ([]byte, error) {
//		tx, err := db.BeginTx(ctx, &sql.TxOptions{ReadOnly: true})
//		if err != nil {
//			return nil, err
//		}
//		defer tx.Rollback()
//		if _, err := tx.ExecContext(ctx, "SET LOCAL statement_timeout = '7s'"); err != nil {
//			return nil, err
//		}
//		if _, err := tx.ExecContext(ctx, "SET LOCAL lock_timeout = '2s'"); err != nil {
//			return nil, err
//		}
//		var b []byte
//		err = tx.QueryRowContext(ctx, q).Scan(&b)
//		return b, err
//	}
//
// A panic inside query is recovered and reported as a "query" stage error.
//
// TimescaleDB: when the catalog query reports a readable
// timescaledb_information.hypertables view and some table is not flagged as a
// hypertable yet, query is called a second time, with a single-row,
// single-JSON-column probe of that view (also marked
// /* zenith:schema-snapshot */), within the same timeout. It flags hypertables
// that have no chunk yet, which pg_catalog alone cannot tell apart from plain
// tables on TimescaleDB 2.32+. Any failure of the probe is ignored and never
// reported. Plain PostgreSQL never runs it.
func CollectPostgresSchemaSnapshotWith(ctx context.Context, query SchemaQueryFunc, opts DbSchemaSnapshotOptions) (*DbSchemaSnapshotInput, error) {
	if opts.Disabled || otelSDKDisabled() {
		return nil, ErrDisabled
	}
	if query == nil {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, errors.New("query function is required for schema snapshot collection"))
	}
	return collectPostgresSchemaSnapshot(ctx, opts, func(queryCtx context.Context, q string) (any, error) {
		raw, err := query(queryCtx, q)
		if raw == nil {
			// Report a nil slice as NULL rather than an unsupported type.
			return nil, err
		}
		return raw, err
	})
}

func collectPostgresSchemaSnapshot(ctx context.Context, opts DbSchemaSnapshotOptions, run schemaQueryRunner) (*DbSchemaSnapshotInput, error) {
	if ctx == nil {
		ctx = context.Background()
	}

	timeout := clampDbSchemaSnapshotTimeout(opts.Timeout)
	queryCtx, cancel := dbSchemaSnapshotContext(ctx, timeout)
	defer cancel()

	raw, err := raceSchemaQuery(queryCtx, run, PostgresSchemaSnapshotSQL)
	if err != nil {
		if queryCtx.Err() != nil {
			return nil, schemaSnapshotError(SchemaSnapshotStageTimeout, 0, fmt.Errorf("query did not finish within %s: %w", timeout, queryCtx.Err()))
		}
		return nil, schemaSnapshotError(SchemaSnapshotStageQuery, 0, err)
	}

	encoded, err := dbSchemaJSONBytes(raw)
	if err != nil {
		return nil, schemaSnapshotError(SchemaSnapshotStageDecode, 0, err)
	}
	snapshot, hypertablesReadable, err := parsePostgresSchemaSnapshot(encoded, opts)
	if err != nil {
		return nil, err
	}
	if hypertablesReadable {
		markEmptyHypertables(queryCtx, run, snapshot)
	}
	return snapshot, nil
}

// schemaQueryRunner runs one catalog query and returns its single JSON column.
type schemaQueryRunner func(ctx context.Context, query string) (any, error)

// raceSchemaQuery returns when run finishes or ctx is done, whichever comes
// first. Drivers are expected to honor ctx, but not all do. Racing the query
// keeps the hard fail-safe timeout even for a non-cancellable driver; the
// buffered channel prevents the late worker from leaking or blocking. A panic
// inside run is returned as an error.
func raceSchemaQuery(ctx context.Context, run schemaQueryRunner, query string) (any, error) {
	type queryResult struct {
		raw any
		err error
	}
	resultCh := make(chan queryResult, 1)
	go func() {
		defer func() {
			if recovered := recover(); recovered != nil {
				resultCh <- queryResult{err: fmt.Errorf("schema snapshot query panicked: %v", recovered)}
			}
		}()
		raw, err := run(ctx, query)
		resultCh <- queryResult{raw: raw, err: err}
	}()
	select {
	case result := <-resultCh:
		return result.raw, result.err
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// markEmptyHypertables flags the tables listed by
// timescaledb_information.hypertables as hypertables. TimescaleDB 2.32+
// creates no insert-blocker trigger, so a hypertable without chunks looks like
// a plain table in pg_catalog. It only probes when some table is not flagged
// yet, shares the collection deadline, and leaves the snapshot unchanged on any
// failure (permissions, cancellation, a driver or test double that does not
// know the query, malformed output).
func markEmptyHypertables(ctx context.Context, run schemaQueryRunner, snapshot *DbSchemaSnapshotInput) {
	pending := false
	for _, table := range snapshot.Tables {
		if !table.IsHypertable {
			pending = true
			break
		}
	}
	if !pending || ctx.Err() != nil {
		return
	}
	raw, err := raceSchemaQuery(ctx, run, timescaleDBHypertablesSQL)
	if err != nil {
		return
	}
	encoded, err := dbSchemaJSONBytes(raw)
	if err != nil {
		return
	}
	var hypertables []struct {
		Schema string `json:"schema"`
		Name   string `json:"name"`
	}
	if json.Unmarshal(encoded, &hypertables) != nil {
		return
	}
	names := make(map[[2]string]struct{}, len(hypertables))
	for _, hypertable := range hypertables {
		names[[2]string{hypertable.Schema, hypertable.Name}] = struct{}{}
	}
	for i := range snapshot.Tables {
		table := &snapshot.Tables[i]
		if _, ok := names[[2]string{table.Schema, table.Name}]; ok {
			table.IsHypertable = true
		}
	}
}

// rawDbIndexMeta is the catalog-query shape of an index: the wire fields plus
// the helper predicate (pg_get_expr(indpred)), which is never sent.
type rawDbIndexMeta struct {
	DbIndexMeta
	Predicate *string `json:"predicate"`
}

type rawDbTableMeta struct {
	DbTableMeta
	Indexes []rawDbIndexMeta `json:"indexes"`
}

type rawDbSchemaSnapshot struct {
	DbSchemaSnapshotInput
	Tables []rawDbTableMeta `json:"tables"`
	// TimescaleDBHypertablesReadable is the catalog query's helper flag (never
	// sent): timescaledb_information.hypertables exists and is readable.
	TimescaleDBHypertablesReadable bool `json:"timescaledb_hypertables_readable"`
}

// ParsePostgresSchemaSnapshot parses the JSON produced by
// PostgresSchemaSnapshotSQL (either the {"tables": [...]} document or a
// {"snapshot": {...}} row wrapper), applies opts metadata overrides,
// normalizes counters and arrays, and redacts partial-index predicates unless
// opts.IncludeIndexPredicates is set. It lets callers that run the catalog
// query themselves produce the exact payload PushDbSchemaSnapshot expects.
// Errors are *SchemaSnapshotError values with the "decode" stage.
func ParsePostgresSchemaSnapshot(raw []byte, opts DbSchemaSnapshotOptions) (*DbSchemaSnapshotInput, error) {
	snapshot, _, err := parsePostgresSchemaSnapshot(raw, opts)
	return snapshot, err
}

// parsePostgresSchemaSnapshot is ParsePostgresSchemaSnapshot plus the catalog
// query's timescaledb_hypertables_readable helper flag.
func parsePostgresSchemaSnapshot(raw []byte, opts DbSchemaSnapshotOptions) (*DbSchemaSnapshotInput, bool, error) {
	encoded := bytes.TrimSpace(raw)
	if len(encoded) == 0 {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageDecode, 0, errors.New("schema snapshot JSON is empty"))
	}

	// Some drivers or test doubles return the row wrapper rather than the raw
	// JSON column. Accept both forms without ever exposing user row data.
	var envelope map[string]json.RawMessage
	if err := json.Unmarshal(encoded, &envelope); err == nil {
		if _, hasTables := envelope["tables"]; !hasTables {
			if nested, ok := envelope["snapshot"]; ok {
				encoded = nested
			}
		}
	}

	var parsed rawDbSchemaSnapshot
	if err := json.Unmarshal(encoded, &parsed); err != nil {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageDecode, 0, err)
	}
	if parsed.Tables == nil {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageDecode, 0, errors.New("schema snapshot payload is missing tables"))
	}

	snapshot := parsed.DbSchemaSnapshotInput
	snapshot.Tables = make([]DbTableMeta, len(parsed.Tables))
	for tableIndex, rawTable := range parsed.Tables {
		table := rawTable.DbTableMeta
		table.Indexes = make([]DbIndexMeta, len(rawTable.Indexes))
		for indexIndex, rawIndex := range rawTable.Indexes {
			index := rawIndex.DbIndexMeta
			index.Definition = redactIndexDefinition(index.Definition, rawIndex.Predicate, opts.IncludeIndexPredicates)
			table.Indexes[indexIndex] = index
		}
		snapshot.Tables[tableIndex] = table
	}

	if value := strings.TrimSpace(opts.DBName); value != "" {
		snapshot.DBName = value
	}
	if value := strings.TrimSpace(opts.Environment); value != "" {
		snapshot.Environment = value
	}
	if value := strings.TrimSpace(opts.Release); value != "" {
		snapshot.Release = value
	}
	if opts.CapturedAtMS > 0 {
		snapshot.CapturedAtMS = opts.CapturedAtMS
	}
	if value := strings.TrimSpace(opts.InstanceID); value != "" {
		snapshot.InstanceID = value
	}
	if strings.TrimSpace(snapshot.DBSystem) == "" {
		snapshot.DBSystem = "postgresql"
	}
	return normalizeDbSchemaSnapshot(&snapshot), parsed.TimescaleDBHypertablesReadable, nil
}

// redactIndexDefinition replaces a partial-index predicate with a placeholder
// so literals (IDs, emails, tenant names) never leave the host. It fails
// closed: when the predicate cannot be located at the end of the definition,
// the definition is dropped entirely.
func redactIndexDefinition(definition string, predicate *string, includePredicates bool) string {
	if includePredicates || definition == "" {
		return definition
	}
	if predicate == nil {
		// Non-partial index. pg_get_indexdef only emits " WHERE " for partial
		// indexes, so a WHERE without a reported predicate means the input did
		// not come from the current catalog query; drop it rather than risk
		// leaking literals.
		if strings.Contains(definition, " WHERE ") {
			return ""
		}
		return definition
	}
	suffix := " WHERE " + *predicate
	if *predicate == "" || !strings.HasSuffix(definition, suffix) {
		return ""
	}
	return strings.TrimSuffix(definition, suffix) + " WHERE " + redactedIndexPredicate
}

func clampNonNegative(value int64) int64 {
	if value < 0 {
		return 0
	}
	return value
}

func cloneStrings(values []string) []string {
	return append([]string{}, values...)
}

// truncateUTF8 cuts value to at most maxBytes without splitting a rune.
func truncateUTF8(value string, maxBytes int) string {
	if len(value) <= maxBytes {
		return value
	}
	cut := maxBytes
	for cut > 0 && !utf8.RuneStart(value[cut]) {
		cut--
	}
	return value[:cut]
}

// normalizeFunctionLabels trims, deduplicates, sorts and caps the
// non-LEAKPROOF function labels; nil when empty so the field is omitted.
func normalizeFunctionLabels(values []string) []string {
	seen := make(map[string]struct{}, len(values))
	out := make([]string, 0, len(values))
	for _, value := range values {
		value = strings.TrimSpace(value)
		if value == "" {
			continue
		}
		if _, dup := seen[value]; dup {
			continue
		}
		seen[value] = struct{}{}
		out = append(out, value)
	}
	if len(out) == 0 {
		return nil
	}
	sort.Strings(out)
	if len(out) > maxDbNonLeakproofFunctions {
		out = out[:maxDbNonLeakproofFunctions]
	}
	return out
}

func normalizeDbSchemaSnapshot(input *DbSchemaSnapshotInput) *DbSchemaSnapshotInput {
	if input == nil {
		return nil
	}
	out := *input
	out.StatsResetMS = clampNonNegative(out.StatsResetMS)
	out.InstanceID = strings.TrimSpace(out.InstanceID)
	out.Tables = append([]DbTableMeta{}, input.Tables...)
	for tableIndex := range out.Tables {
		table := &out.Tables[tableIndex]
		table.RowEstimate = clampNonNegative(table.RowEstimate)
		table.DeadTuples = clampNonNegative(table.DeadTuples)
		table.TableBytes = clampNonNegative(table.TableBytes)
		table.IndexBytes = clampNonNegative(table.IndexBytes)
		table.SeqScan = clampNonNegative(table.SeqScan)
		table.IdxScan = clampNonNegative(table.IdxScan)
		table.NTupIns = clampNonNegative(table.NTupIns)
		table.NTupUpd = clampNonNegative(table.NTupUpd)
		table.NTupDel = clampNonNegative(table.NTupDel)
		table.PartitionCount = clampNonNegative(table.PartitionCount)
		table.Columns = append([]DbColumnMeta{}, table.Columns...)
		table.Constraints = append([]DbConstraintMeta{}, table.Constraints...)
		table.Indexes = append([]DbIndexMeta{}, table.Indexes...)
		table.RLSEnabled = table.RLSEnabled || table.RLSForced
		for columnIndex := range table.Columns {
			column := &table.Columns[columnIndex]
			column.Comment = truncateUTF8(strings.TrimSpace(column.Comment), maxDbColumnCommentBytes)
		}

		for constraintIndex := range table.Constraints {
			constraint := &table.Constraints[constraintIndex]
			constraint.Kind = strings.ToLower(strings.TrimSpace(constraint.Kind))
			constraint.Columns = cloneStrings(constraint.Columns)
			constraint.RefColumns = cloneStrings(constraint.RefColumns)
		}
		for indexIndex := range table.Indexes {
			index := &table.Indexes[indexIndex]
			index.Columns = cloneStrings(index.Columns)
			index.IdxScan = clampNonNegative(index.IdxScan)
			index.IndexBytes = clampNonNegative(index.IndexBytes)
			index.NonLeakproofFunctions = normalizeFunctionLabels(index.NonLeakproofFunctions)
		}
	}
	return &out
}

// encodeDbSchemaSnapshotPayload marshals snapshot and gzip-compresses it when
// the JSON exceeds MaxDbSchemaSnapshotPayloadBytes. It fails locally with the
// "size" stage when the payload cannot fit, so no request is wasted on a 413.
func encodeDbSchemaSnapshotPayload(snapshot *DbSchemaSnapshotInput) (body []byte, gzipped bool, err error) {
	payload, err := json.Marshal(normalizeDbSchemaSnapshot(snapshot))
	if err != nil {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageEncode, 0, err)
	}
	if len(payload) <= MaxDbSchemaSnapshotPayloadBytes {
		return payload, false, nil
	}
	if len(payload) > MaxDbSchemaSnapshotDecompressedBytes {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageSize, 0, fmt.Errorf(
			"encoded snapshot is %d bytes, exceeding the %d byte uncompressed limit; reduce the number of tables captured",
			len(payload), MaxDbSchemaSnapshotDecompressedBytes))
	}

	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	if _, err := writer.Write(payload); err != nil {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageEncode, 0, fmt.Errorf("gzip snapshot: %w", err))
	}
	if err := writer.Close(); err != nil {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageEncode, 0, fmt.Errorf("gzip snapshot: %w", err))
	}
	if compressed.Len() > MaxDbSchemaSnapshotPayloadBytes {
		return nil, false, schemaSnapshotError(SchemaSnapshotStageSize, 0, fmt.Errorf(
			"gzip-compressed snapshot is %d bytes (%d uncompressed), exceeding the %d byte request limit; reduce the number of tables captured",
			compressed.Len(), len(payload), MaxDbSchemaSnapshotPayloadBytes))
	}
	return compressed.Bytes(), true, nil
}

// PushDbSchemaSnapshot uploads snapshot using only the server-to-server OTLP
// key. It deliberately never falls back to the browser ingest API key.
//
// JSON larger than MaxDbSchemaSnapshotPayloadBytes is sent with
// Content-Encoding: gzip; payloads that still cannot fit fail locally with a
// "size" stage error without making a request. Failures are
// *SchemaSnapshotError values; ErrDisabled is returned when the client is
// disabled or OTEL_SDK_DISABLED=true (checked on every call, like collection).
//
// An empty snapshot Environment or Release is filled from Config.Environment /
// Config.Release so services sharing a database land on the same
// (db_name, environment) key. The caller's snapshot is not modified.
func (c *Client) PushDbSchemaSnapshot(ctx context.Context, snapshot *DbSchemaSnapshotInput) (*DbSchemaSnapshotAck, error) {
	if c == nil {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, errors.New("client is nil"))
	}
	if c.disabled || c.otelDisabled || otelSDKDisabled() {
		return nil, ErrDisabled
	}
	if snapshot == nil {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, errors.New("schema snapshot is required"))
	}
	otlpKey := strings.TrimSpace(c.otlpKey)
	if otlpKey == "" {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, errors.New("OTLPKey is required for schema snapshot upload"))
	}
	endpoint := strings.TrimSpace(c.dbSchemaSnapshotEndpoint)
	if endpoint == "" {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, errors.New("schema snapshot endpoint is not configured"))
	}
	if ctx == nil {
		ctx = context.Background()
	}

	outgoing := *snapshot
	if strings.TrimSpace(outgoing.Environment) == "" {
		outgoing.Environment = c.environment
	}
	if strings.TrimSpace(outgoing.Release) == "" {
		outgoing.Release = c.release
	}
	payload, gzipped, err := encodeDbSchemaSnapshotPayload(&outgoing)
	if err != nil {
		return nil, err
	}

	requestCtx, cancel := dbSchemaSnapshotContext(ctx, maxDbSchemaSnapshotTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, schemaSnapshotError(SchemaSnapshotStageConfig, 0, fmt.Errorf("create request: %w", err))
	}
	req.Header.Set("Authorization", "Bearer "+otlpKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if gzipped {
		req.Header.Set("Content-Encoding", "gzip")
	}

	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: maxDbSchemaSnapshotTimeout}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		if requestCtx.Err() != nil {
			return nil, schemaSnapshotError(SchemaSnapshotStageTimeout, 0, fmt.Errorf("upload canceled: %w", requestCtx.Err()))
		}
		return nil, schemaSnapshotError(SchemaSnapshotStageNetwork, 0, err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		message := strings.TrimSpace(string(body))
		if message == "" {
			message = http.StatusText(resp.StatusCode)
		}
		stage := SchemaSnapshotStageHTTP
		if resp.StatusCode == http.StatusRequestEntityTooLarge {
			stage = SchemaSnapshotStageSize
		}
		return nil, schemaSnapshotError(stage, resp.StatusCode, fmt.Errorf("upload returned HTTP %d: %s", resp.StatusCode, message))
	}

	var ack DbSchemaSnapshotAck
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1024*1024)).Decode(&ack); err != nil {
		if requestCtx.Err() != nil {
			return nil, schemaSnapshotError(SchemaSnapshotStageTimeout, 0, fmt.Errorf("reading ack: %w", requestCtx.Err()))
		}
		return nil, schemaSnapshotError(SchemaSnapshotStageAck, 0, fmt.Errorf("decode ack: %w", err))
	}
	if ack.Status == "" || ack.SnapshotID == "" {
		return nil, schemaSnapshotError(SchemaSnapshotStageAck, 0, errors.New("ack is malformed: status and snapshot_id are required"))
	}
	return &ack, nil
}
