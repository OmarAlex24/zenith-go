package zenith

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"
)

// PostgresSchemaSnapshotSQL reads only PostgreSQL catalog metadata. It never
// reads rows from user tables and returns one JSON object in a snapshot column.
const PostgresSchemaSnapshotSQL = `WITH user_tables AS (
    SELECT
        n.nspname::text AS schema_name,
        cls.relname::text AS table_name,
        cls.oid AS table_oid
    FROM pg_catalog.pg_class cls
    JOIN pg_catalog.pg_namespace n ON n.oid = cls.relnamespace
    JOIN information_schema.tables ist
      ON ist.table_schema = n.nspname
     AND ist.table_name = cls.relname
    WHERE cls.relkind IN ('r', 'p')
      AND n.nspname NOT IN ('pg_catalog', 'information_schema', 'pg_toast')
      AND n.nspname NOT LIKE 'pg\_toast%' ESCAPE '\'
      AND ist.table_type = 'BASE TABLE'
),
primary_key_columns AS (
    SELECT
        con.conrelid AS table_oid,
        att.attname::text AS column_name
    FROM pg_catalog.pg_constraint con
    JOIN LATERAL unnest(con.conkey) AS key_columns(attnum) ON TRUE
    JOIN pg_catalog.pg_attribute att
      ON att.attrelid = con.conrelid
     AND att.attnum = key_columns.attnum
    WHERE con.contype = 'p'
),
columns_meta AS (
    SELECT
        ut.table_oid,
        jsonb_agg(
            jsonb_build_object(
                'name', col.column_name,
                'data_type', CASE WHEN col.data_type = 'USER-DEFINED' THEN col.udt_name ELSE col.data_type END,
                'nullable', col.is_nullable = 'YES',
                'has_default', col.column_default IS NOT NULL,
                'is_primary_key', pk.column_name IS NOT NULL
            )
            ORDER BY col.ordinal_position
        ) AS columns_json
    FROM user_tables ut
    JOIN information_schema.columns col
      ON col.table_schema = ut.schema_name
     AND col.table_name = ut.table_name
    LEFT JOIN primary_key_columns pk
      ON pk.table_oid = ut.table_oid
     AND pk.column_name = col.column_name
    GROUP BY ut.table_oid
),
local_constraint_columns AS (
    SELECT
        con.oid AS constraint_oid,
        array_agg(att.attname::text ORDER BY key_columns.ord) FILTER (WHERE att.attname IS NOT NULL) AS columns
    FROM pg_catalog.pg_constraint con
    LEFT JOIN LATERAL generate_series(1, COALESCE(array_length(con.conkey, 1), 0)) AS key_columns(ord) ON TRUE
    LEFT JOIN pg_catalog.pg_attribute att
      ON att.attrelid = con.conrelid
     AND att.attnum = con.conkey[key_columns.ord]
    GROUP BY con.oid
),
ref_constraint_columns AS (
    SELECT
        con.oid AS constraint_oid,
        array_agg(att.attname::text ORDER BY key_columns.ord) FILTER (WHERE att.attname IS NOT NULL) AS columns
    FROM pg_catalog.pg_constraint con
    LEFT JOIN LATERAL generate_series(1, COALESCE(array_length(con.confkey, 1), 0)) AS key_columns(ord) ON TRUE
    LEFT JOIN pg_catalog.pg_attribute att
      ON att.attrelid = con.confrelid
     AND att.attnum = con.confkey[key_columns.ord]
    GROUP BY con.oid
),
constraints_meta AS (
    SELECT
        ut.table_oid,
        jsonb_agg(
            jsonb_build_object(
                'name', con.conname,
                'kind', CASE con.contype
                    WHEN 'p' THEN 'primary_key'
                    WHEN 'f' THEN 'foreign_key'
                    WHEN 'u' THEN 'unique'
                    WHEN 'c' THEN 'check'
                END,
                'columns', COALESCE(to_jsonb(lcc.columns), '[]'::jsonb),
                'ref_schema', ref_ns.nspname,
                'ref_table', ref_cls.relname,
                'ref_columns', COALESCE(to_jsonb(rcc.columns), '[]'::jsonb)
            )
            ORDER BY con.conname
        ) AS constraints_json
    FROM user_tables ut
    JOIN pg_catalog.pg_constraint con ON con.conrelid = ut.table_oid
    LEFT JOIN pg_catalog.pg_class ref_cls ON ref_cls.oid = con.confrelid
    LEFT JOIN pg_catalog.pg_namespace ref_ns ON ref_ns.oid = ref_cls.relnamespace
    LEFT JOIN local_constraint_columns lcc ON lcc.constraint_oid = con.oid
    LEFT JOIN ref_constraint_columns rcc ON rcc.constraint_oid = con.oid
    WHERE con.contype IN ('p', 'f', 'u', 'c')
    GROUP BY ut.table_oid
),
index_columns AS (
    SELECT
        idx.indexrelid,
        array_agg(att.attname::text ORDER BY key_columns.ord) FILTER (WHERE att.attname IS NOT NULL) AS columns
    FROM pg_catalog.pg_index idx
    LEFT JOIN LATERAL generate_series(0, idx.indnatts - 1) AS key_columns(ord) ON TRUE
    LEFT JOIN pg_catalog.pg_attribute att
      ON att.attrelid = idx.indrelid
     AND att.attnum = idx.indkey[key_columns.ord]
    GROUP BY idx.indexrelid
),
index_objects AS (
    SELECT
        ut.table_oid,
        idxcls.relname::text AS index_name,
        pg_catalog.pg_relation_size(idx.indexrelid)::bigint AS index_bytes,
        jsonb_build_object(
            'name', idxcls.relname,
            'columns', COALESCE(to_jsonb(ic.columns), '[]'::jsonb),
            'is_unique', idx.indisunique,
            'is_primary', idx.indisprimary,
            'is_valid', idx.indisvalid,
            'idx_scan', COALESCE(sui.idx_scan, 0),
            'index_bytes', pg_catalog.pg_relation_size(idx.indexrelid)::bigint,
            'definition', pgi.indexdef
        ) AS index_json
    FROM user_tables ut
    JOIN pg_catalog.pg_index idx ON idx.indrelid = ut.table_oid
    JOIN pg_catalog.pg_class idxcls ON idxcls.oid = idx.indexrelid
    JOIN pg_catalog.pg_indexes pgi
      ON pgi.schemaname = ut.schema_name
     AND pgi.tablename = ut.table_name
     AND pgi.indexname = idxcls.relname
    LEFT JOIN pg_catalog.pg_stat_user_indexes sui ON sui.indexrelid = idx.indexrelid
    LEFT JOIN index_columns ic ON ic.indexrelid = idx.indexrelid
),
indexes_meta AS (
    SELECT
        table_oid,
        jsonb_agg(index_json ORDER BY index_name) AS indexes_json,
        COALESCE(sum(index_bytes), 0)::bigint AS total_index_bytes
    FROM index_objects
    GROUP BY table_oid
),
table_objects AS (
    SELECT
        ut.schema_name,
        ut.table_name,
        COALESCE(st.n_live_tup, 0)::bigint AS row_estimate,
        COALESCE(st.n_dead_tup, 0)::bigint AS dead_tuples,
        pg_catalog.pg_relation_size(ut.table_oid)::bigint AS table_bytes,
        COALESCE(im.total_index_bytes, 0)::bigint AS index_bytes,
        COALESCE(st.seq_scan, 0)::bigint AS seq_scan,
        COALESCE(st.idx_scan, 0)::bigint AS idx_scan,
        COALESCE(st.n_tup_ins, 0)::bigint AS n_tup_ins,
        COALESCE(st.n_tup_upd, 0)::bigint AS n_tup_upd,
        COALESCE(st.n_tup_del, 0)::bigint AS n_tup_del,
        CASE
            WHEN st.last_autovacuum IS NULL THEN NULL
            ELSE floor(EXTRACT(EPOCH FROM st.last_autovacuum) * 1000)::bigint
        END AS last_autovacuum_ms,
        COALESCE(cm.columns_json, '[]'::jsonb) AS columns_json,
        COALESCE(constraint_meta.constraints_json, '[]'::jsonb) AS constraints_json,
        COALESCE(im.indexes_json, '[]'::jsonb) AS indexes_json
    FROM user_tables ut
    LEFT JOIN pg_catalog.pg_stat_user_tables st ON st.relid = ut.table_oid
    LEFT JOIN columns_meta cm ON cm.table_oid = ut.table_oid
    LEFT JOIN constraints_meta constraint_meta ON constraint_meta.table_oid = ut.table_oid
    LEFT JOIN indexes_meta im ON im.table_oid = ut.table_oid
)
SELECT jsonb_build_object(
    'tables', COALESCE(
        jsonb_agg(
            jsonb_build_object(
                'schema', schema_name,
                'name', table_name,
                'row_estimate', row_estimate,
                'dead_tuples', dead_tuples,
                'table_bytes', table_bytes,
                'index_bytes', index_bytes,
                'seq_scan', seq_scan,
                'idx_scan', idx_scan,
                'n_tup_ins', n_tup_ins,
                'n_tup_upd', n_tup_upd,
                'n_tup_del', n_tup_del,
                'last_autovacuum_ms', last_autovacuum_ms,
                'columns', columns_json,
                'constraints', constraints_json,
                'indexes', indexes_json
            )
            ORDER BY schema_name, table_name
        ),
        '[]'::jsonb
    )
) AS snapshot
FROM table_objects`

const (
	defaultDbSchemaSnapshotTimeout = 8 * time.Second
	minDbSchemaSnapshotTimeout     = 100 * time.Millisecond
	maxDbSchemaSnapshotTimeout     = 10 * time.Second
)

// DbColumnMeta matches the Phase 8 database schema wire contract.
type DbColumnMeta struct {
	Name         string `json:"name"`
	DataType     string `json:"data_type"`
	Nullable     bool   `json:"nullable"`
	HasDefault   bool   `json:"has_default"`
	IsPrimaryKey bool   `json:"is_primary_key"`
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
type DbIndexMeta struct {
	Name       string   `json:"name"`
	Columns    []string `json:"columns"`
	IsUnique   bool     `json:"is_unique"`
	IsPrimary  bool     `json:"is_primary"`
	IsValid    bool     `json:"is_valid"`
	IdxScan    int64    `json:"idx_scan"`
	IndexBytes int64    `json:"index_bytes"`
	Definition string   `json:"definition,omitempty"`
}

// DbTableMeta matches the Phase 8 database schema wire contract.
type DbTableMeta struct {
	Schema           string             `json:"schema"`
	Name             string             `json:"name"`
	RowEstimate      int64              `json:"row_estimate"`
	DeadTuples       int64              `json:"dead_tuples"`
	TableBytes       int64              `json:"table_bytes"`
	IndexBytes       int64              `json:"index_bytes"`
	SeqScan          int64              `json:"seq_scan"`
	IdxScan          int64              `json:"idx_scan"`
	NTupIns          int64              `json:"n_tup_ins"`
	NTupUpd          int64              `json:"n_tup_upd"`
	NTupDel          int64              `json:"n_tup_del"`
	LastAutovacuumMS int64              `json:"last_autovacuum_ms,omitempty"`
	Columns          []DbColumnMeta     `json:"columns"`
	Constraints      []DbConstraintMeta `json:"constraints"`
	Indexes          []DbIndexMeta      `json:"indexes"`
}

// DbSchemaSnapshotInput is the payload accepted by POST /api/db/schema-snapshot.
type DbSchemaSnapshotInput struct {
	DBName       string        `json:"db_name,omitempty"`
	DBSystem     string        `json:"db_system,omitempty"`
	Environment  string        `json:"environment,omitempty"`
	Release      string        `json:"release,omitempty"`
	CapturedAtMS int64         `json:"captured_at_ms,omitempty"`
	Tables       []DbTableMeta `json:"tables"`
}

// DbSchemaSnapshotOptions configures CollectPostgresSchemaSnapshot.
type DbSchemaSnapshotOptions struct {
	DBName       string
	Environment  string
	Release      string
	CapturedAtMS int64
	Timeout      time.Duration
}

// DbSchemaSnapshotAck is returned by POST /api/db/schema-snapshot.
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
		if len(value) == 0 {
			return nil, errors.New("schema snapshot column was empty")
		}
		return value, nil
	case []byte:
		if len(value) == 0 {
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

// CollectPostgresSchemaSnapshot collects PostgreSQL catalog metadata using db.
// The query is metadata-only and bounded to at most ten seconds. It returns an
// error instead of panicking for nil handles, malformed driver values, or
// cancellation.
func CollectPostgresSchemaSnapshot(ctx context.Context, db *sql.DB, opts DbSchemaSnapshotOptions) (*DbSchemaSnapshotInput, error) {
	if db == nil {
		return nil, errors.New("zenith: db is required for schema snapshot collection")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	timeout := clampDbSchemaSnapshotTimeout(opts.Timeout)
	queryCtx, cancel := dbSchemaSnapshotContext(ctx, timeout)
	defer cancel()

	type queryResult struct {
		raw any
		err error
	}
	// database/sql drivers are expected to honor ctx, but not all do. Racing the
	// scan keeps the hard fail-safe timeout even for a non-cancellable driver;
	// the buffered channel prevents the late worker from leaking or panicking.
	resultCh := make(chan queryResult, 1)
	go func() {
		var raw any
		err := db.QueryRowContext(queryCtx, PostgresSchemaSnapshotSQL).Scan(&raw)
		resultCh <- queryResult{raw: raw, err: err}
	}()

	var raw any
	select {
	case result := <-resultCh:
		if result.err != nil {
			if queryCtx.Err() != nil {
				return nil, fmt.Errorf("zenith: schema snapshot query canceled: %w", queryCtx.Err())
			}
			return nil, fmt.Errorf("zenith: schema snapshot query failed: %w", result.err)
		}
		raw = result.raw
	case <-queryCtx.Done():
		return nil, fmt.Errorf("zenith: schema snapshot query canceled: %w", queryCtx.Err())
	}

	encoded, err := dbSchemaJSONBytes(raw)
	if err != nil {
		return nil, fmt.Errorf("zenith: schema snapshot result invalid: %w", err)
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

	var snapshot DbSchemaSnapshotInput
	if err := json.Unmarshal(encoded, &snapshot); err != nil {
		return nil, fmt.Errorf("zenith: decode schema snapshot: %w", err)
	}
	if snapshot.Tables == nil {
		return nil, errors.New("zenith: schema snapshot payload is missing tables")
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
	if strings.TrimSpace(snapshot.DBSystem) == "" {
		snapshot.DBSystem = "postgresql"
	}
	return normalizeDbSchemaSnapshot(&snapshot), nil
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

func normalizeDbSchemaSnapshot(input *DbSchemaSnapshotInput) *DbSchemaSnapshotInput {
	if input == nil {
		return nil
	}
	out := *input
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
		table.Columns = append([]DbColumnMeta{}, table.Columns...)
		table.Constraints = append([]DbConstraintMeta{}, table.Constraints...)
		table.Indexes = append([]DbIndexMeta{}, table.Indexes...)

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
		}
	}
	return &out
}

// PushDbSchemaSnapshot uploads snapshot using only the server-to-server OTLP
// key. It deliberately never falls back to the browser ingest API key.
func (c *Client) PushDbSchemaSnapshot(ctx context.Context, snapshot *DbSchemaSnapshotInput) (*DbSchemaSnapshotAck, error) {
	if c == nil {
		return nil, errors.New("zenith: client is nil")
	}
	if snapshot == nil {
		return nil, errors.New("zenith: schema snapshot is required")
	}
	otlpKey := strings.TrimSpace(c.otlpKey)
	if otlpKey == "" {
		return nil, errors.New("zenith: OTLPKey is required for schema snapshot upload")
	}
	endpoint := strings.TrimSpace(c.dbSchemaSnapshotEndpoint)
	if endpoint == "" {
		return nil, errors.New("zenith: schema snapshot endpoint is not configured")
	}
	if ctx == nil {
		ctx = context.Background()
	}

	payload, err := json.Marshal(normalizeDbSchemaSnapshot(snapshot))
	if err != nil {
		return nil, fmt.Errorf("zenith: encode schema snapshot: %w", err)
	}

	requestCtx, cancel := dbSchemaSnapshotContext(ctx, maxDbSchemaSnapshotTimeout)
	defer cancel()
	req, err := http.NewRequestWithContext(requestCtx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return nil, fmt.Errorf("zenith: create schema snapshot request: %w", err)
	}
	req.Header.Set("Authorization", "Bearer "+otlpKey)
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")

	httpClient := c.httpClient
	if httpClient == nil {
		httpClient = &http.Client{Timeout: maxDbSchemaSnapshotTimeout}
	}
	resp, err := httpClient.Do(req)
	if err != nil {
		if requestCtx.Err() != nil {
			return nil, fmt.Errorf("zenith: schema snapshot upload canceled: %w", requestCtx.Err())
		}
		return nil, fmt.Errorf("zenith: schema snapshot upload network error: %w", err)
	}
	defer func() {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1024))
		_ = resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return nil, fmt.Errorf("zenith: schema snapshot upload returned HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(body)))
	}

	var ack DbSchemaSnapshotAck
	if err := json.NewDecoder(io.LimitReader(resp.Body, 1024*1024)).Decode(&ack); err != nil {
		return nil, fmt.Errorf("zenith: decode schema snapshot ack: %w", err)
	}
	if ack.Status == "" || ack.SnapshotID == "" {
		return nil, errors.New("zenith: schema snapshot ack is malformed")
	}
	return &ack, nil
}
