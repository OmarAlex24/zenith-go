package zenith

// PostgresSchemaSnapshotSQL reads only PostgreSQL catalog metadata (pg_catalog
// plus the pg_stat_get_* / pg_relation_size accessors). It never reads rows from
// user tables, never touches information_schema (so coverage does not depend on
// the connecting role's table privileges), and returns one JSON object in a
// snapshot column. The leading /* zenith:schema-snapshot */ marker lets DB
// tracers and Zenith's own Slow SQL views recognize the query.
//
// Table set: ordinary and partitioned tables that are not partitions,
// inheritance children, TimescaleDB chunks/internal tables, extension members
// or temporary tables. System tables (pg_catalog and the SQL-standard
// information schema tables) are skipped via oid >= 16384
// (FirstNormalObjectId: created after initdb), which also keeps the query text
// free of any information schema reference. Statistics of all descendants (native partitions at any
// depth, inheritance children, TimescaleDB chunks) are rolled up into the root
// table (partition_count reports how many), and descendant index statistics are
// rolled up into the matching parent index (index inheritance first, otherwise
// a 1:1 pairing by column list, key count, uniqueness, predicate and
// expressions). index.predicate carries the partial-index WHERE expression so
// SDK parsers can redact literals from index.definition.
//
// The canonical copy is testdata/postgres_schema_snapshot.sql; this constant
// and the JS POSTGRES_SCHEMA_SNAPSHOT_SQL must stay byte-identical to it.
// Regression harness: scripts/schema-snapshot-regression.sh.
const PostgresSchemaSnapshotSQL = `/* zenith:schema-snapshot */
WITH RECURSIVE root_tables AS MATERIALIZED (
    SELECT
        cls.oid AS table_oid,
        n.nspname::text AS schema_name,
        cls.relname::text AS table_name
    FROM pg_catalog.pg_class cls
    JOIN pg_catalog.pg_namespace n ON n.oid = cls.relnamespace
    WHERE cls.relkind IN ('r', 'p')
      AND cls.relpersistence <> 't'
      AND NOT cls.relispartition
      AND cls.oid >= 16384
      AND n.nspname NOT IN ('pg_catalog', 'timescaledb_information', 'timescaledb_experimental')
      AND n.nspname !~ '^pg_(toast|temp_)'
      AND left(n.nspname, 12) <> '_timescaledb'
      AND NOT EXISTS (
          SELECT 1
          FROM pg_catalog.pg_inherits parent_link
          WHERE parent_link.inhrelid = cls.oid
      )
      AND NOT EXISTS (
          SELECT 1
          FROM pg_catalog.pg_depend ext_dep
          WHERE ext_dep.classid = 'pg_catalog.pg_class'::pg_catalog.regclass
            AND ext_dep.objid = cls.oid
            AND ext_dep.deptype = 'e'
      )
),
table_tree (root_oid, rel_oid) AS (
    SELECT table_oid, table_oid
    FROM root_tables
    UNION
    SELECT tt.root_oid, inh.inhrelid
    FROM table_tree tt
    JOIN pg_catalog.pg_inherits inh ON inh.inhparent = tt.rel_oid
),
descendant_relations AS MATERIALIZED (
    SELECT root_oid, rel_oid
    FROM table_tree
    WHERE rel_oid <> root_oid
),
tree_relations AS MATERIALIZED (
    SELECT DISTINCT rel_oid
    FROM table_tree
),
relation_indexes AS MATERIALIZED (
    SELECT
        idx.indrelid AS rel_oid,
        idx.indexrelid AS index_oid,
        idxcls.relname::text AS index_name,
        idx.indisunique,
        idx.indisprimary,
        idx.indisvalid,
        idx.indnkeyatts,
        idx.indnatts,
        idx.indkey,
        pg_catalog.pg_get_expr(idx.indpred, idx.indrelid) AS predicate,
        pg_catalog.pg_get_expr(idx.indexprs, idx.indrelid) AS expressions,
        pg_catalog.pg_relation_size(idx.indexrelid)::bigint AS index_bytes,
        pg_catalog.pg_stat_get_numscans(idx.indexrelid)::bigint AS idx_scan
    FROM tree_relations tr
    JOIN pg_catalog.pg_index idx ON idx.indrelid = tr.rel_oid
    JOIN pg_catalog.pg_class idxcls ON idxcls.oid = idx.indexrelid
),
relation_index_columns AS MATERIALIZED (
    SELECT
        ri.index_oid,
        COALESCE(
            array_agg(att.attname::text ORDER BY key_columns.ord) FILTER (WHERE att.attname IS NOT NULL),
            ARRAY[]::text[]
        ) AS columns
    FROM relation_indexes ri
    LEFT JOIN LATERAL generate_series(0, ri.indnatts - 1) AS key_columns(ord) ON TRUE
    LEFT JOIN pg_catalog.pg_attribute att
      ON att.attrelid = ri.rel_oid
     AND att.attnum = ri.indkey[key_columns.ord]
    GROUP BY ri.index_oid
),
relation_index_totals AS MATERIALIZED (
    SELECT
        rel_oid,
        sum(index_bytes)::bigint AS index_bytes,
        sum(idx_scan)::bigint AS idx_scan
    FROM relation_indexes
    GROUP BY rel_oid
),
index_tree (parent_index_oid, child_index_oid) AS (
    SELECT ri.index_oid, inh.inhrelid
    FROM relation_indexes ri
    JOIN root_tables rt ON rt.table_oid = ri.rel_oid
    JOIN pg_catalog.pg_inherits inh ON inh.inhparent = ri.index_oid
    UNION
    SELECT it.parent_index_oid, inh.inhrelid
    FROM index_tree it
    JOIN pg_catalog.pg_inherits inh ON inh.inhparent = it.child_index_oid
),
inherited_index_children AS MATERIALIZED (
    SELECT it.parent_index_oid, it.child_index_oid, ri.rel_oid
    FROM index_tree it
    JOIN relation_indexes ri ON ri.index_oid = it.child_index_oid
),
index_signatures AS MATERIALIZED (
    SELECT
        ri.rel_oid,
        ri.index_oid,
        ri.index_name,
        ric.columns,
        ri.indnkeyatts,
        ri.indisunique,
        COALESCE(ri.predicate, '') AS predicate_sig,
        COALESCE(ri.expressions, '') AS expressions_sig
    FROM relation_indexes ri
    JOIN relation_index_columns ric ON ric.index_oid = ri.index_oid
),
fallback_parents AS MATERIALIZED (
    SELECT
        dr.root_oid,
        dr.rel_oid,
        sig.index_oid,
        sig.columns,
        sig.indnkeyatts,
        sig.indisunique,
        sig.predicate_sig,
        sig.expressions_sig,
        row_number() OVER (
            PARTITION BY dr.root_oid, dr.rel_oid, sig.columns, sig.indnkeyatts, sig.indisunique, sig.predicate_sig, sig.expressions_sig
            ORDER BY sig.index_name, sig.index_oid
        ) AS sig_rank
    FROM descendant_relations dr
    JOIN index_signatures sig ON sig.rel_oid = dr.root_oid
    WHERE NOT EXISTS (
        SELECT 1
        FROM inherited_index_children iic
        WHERE iic.parent_index_oid = sig.index_oid
          AND iic.rel_oid = dr.rel_oid
    )
),
fallback_children AS MATERIALIZED (
    SELECT
        dr.root_oid,
        dr.rel_oid,
        sig.index_oid,
        sig.columns,
        sig.indnkeyatts,
        sig.indisunique,
        sig.predicate_sig,
        sig.expressions_sig,
        row_number() OVER (
            PARTITION BY dr.root_oid, dr.rel_oid, sig.columns, sig.indnkeyatts, sig.indisunique, sig.predicate_sig, sig.expressions_sig
            ORDER BY sig.index_name, sig.index_oid
        ) AS sig_rank
    FROM descendant_relations dr
    JOIN index_signatures sig ON sig.rel_oid = dr.rel_oid
    WHERE NOT EXISTS (
        SELECT 1
        FROM pg_catalog.pg_inherits index_link
        WHERE index_link.inhrelid = sig.index_oid
    )
),
index_matches AS MATERIALIZED (
    SELECT parent_index_oid, child_index_oid
    FROM inherited_index_children
    UNION
    SELECT fp.index_oid, fc.index_oid
    FROM fallback_parents fp
    JOIN fallback_children fc
      ON fc.root_oid = fp.root_oid
     AND fc.rel_oid = fp.rel_oid
     AND fc.sig_rank = fp.sig_rank
     AND fc.columns = fp.columns
     AND fc.indnkeyatts = fp.indnkeyatts
     AND fc.indisunique = fp.indisunique
     AND fc.predicate_sig = fp.predicate_sig
     AND fc.expressions_sig = fp.expressions_sig
),
index_rollup AS MATERIALIZED (
    SELECT
        im.parent_index_oid,
        sum(ri.idx_scan)::bigint AS idx_scan,
        sum(ri.index_bytes)::bigint AS index_bytes
    FROM index_matches im
    JOIN relation_indexes ri ON ri.index_oid = im.child_index_oid
    GROUP BY im.parent_index_oid
),
table_rollup AS MATERIALIZED (
    SELECT
        tt.root_oid AS table_oid,
        (count(*) - 1)::bigint AS partition_count,
        sum(pg_catalog.pg_stat_get_live_tuples(tt.rel_oid))::bigint AS row_estimate,
        sum(pg_catalog.pg_stat_get_dead_tuples(tt.rel_oid))::bigint AS dead_tuples,
        sum(pg_catalog.pg_relation_size(tt.rel_oid))::bigint AS table_bytes,
        sum(COALESCE(rit.index_bytes, 0))::bigint AS index_bytes,
        sum(pg_catalog.pg_stat_get_numscans(tt.rel_oid))::bigint AS seq_scan,
        sum(COALESCE(rit.idx_scan, 0))::bigint AS idx_scan,
        sum(pg_catalog.pg_stat_get_tuples_inserted(tt.rel_oid))::bigint AS n_tup_ins,
        sum(pg_catalog.pg_stat_get_tuples_updated(tt.rel_oid))::bigint AS n_tup_upd,
        sum(pg_catalog.pg_stat_get_tuples_deleted(tt.rel_oid))::bigint AS n_tup_del,
        max(pg_catalog.pg_stat_get_last_autovacuum_time(tt.rel_oid)) AS last_autovacuum
    FROM table_tree tt
    LEFT JOIN relation_index_totals rit ON rit.rel_oid = tt.rel_oid
    GROUP BY tt.root_oid
),
primary_key_columns AS MATERIALIZED (
    SELECT DISTINCT
        con.conrelid AS table_oid,
        key_columns.attnum
    FROM root_tables rt
    JOIN pg_catalog.pg_constraint con
      ON con.conrelid = rt.table_oid
     AND con.contype = 'p'
    CROSS JOIN LATERAL unnest(con.conkey) AS key_columns(attnum)
),
columns_meta AS MATERIALIZED (
    SELECT
        att.attrelid AS table_oid,
        jsonb_agg(
            jsonb_build_object(
                'name', att.attname,
                'data_type', CASE
                    WHEN typ.typtype = 'd' THEN
                        CASE
                            WHEN base_typ.typelem <> 0 AND base_typ.typlen = -1 THEN 'ARRAY'
                            WHEN base_ns.nspname = 'pg_catalog' THEN pg_catalog.format_type(typ.typbasetype, NULL)
                            ELSE COALESCE(base_typ.typname, typ.typname)::text
                        END
                    ELSE
                        CASE
                            WHEN typ.typelem <> 0 AND typ.typlen = -1 THEN 'ARRAY'
                            WHEN typ_ns.nspname = 'pg_catalog' THEN pg_catalog.format_type(att.atttypid, NULL)
                            ELSE typ.typname::text
                        END
                END,
                'nullable', NOT (att.attnotnull OR (typ.typtype = 'd' AND typ.typnotnull)),
                'has_default', att.attgenerated = '' AND def.adrelid IS NOT NULL,
                'is_primary_key', pk.attnum IS NOT NULL
            )
            ORDER BY att.attnum
        ) AS columns_json
    FROM root_tables rt
    JOIN pg_catalog.pg_attribute att
      ON att.attrelid = rt.table_oid
     AND att.attnum > 0
     AND NOT att.attisdropped
    JOIN pg_catalog.pg_type typ ON typ.oid = att.atttypid
    JOIN pg_catalog.pg_namespace typ_ns ON typ_ns.oid = typ.typnamespace
    LEFT JOIN pg_catalog.pg_type base_typ
      ON typ.typtype = 'd'
     AND base_typ.oid = typ.typbasetype
    LEFT JOIN pg_catalog.pg_namespace base_ns ON base_ns.oid = base_typ.typnamespace
    LEFT JOIN pg_catalog.pg_attrdef def
      ON def.adrelid = att.attrelid
     AND def.adnum = att.attnum
    LEFT JOIN primary_key_columns pk
      ON pk.table_oid = att.attrelid
     AND pk.attnum = att.attnum
    GROUP BY att.attrelid
),
table_constraints AS MATERIALIZED (
    SELECT
        con.oid AS constraint_oid,
        con.conrelid AS table_oid,
        con.conname,
        con.contype,
        con.conkey,
        con.confrelid,
        con.confkey
    FROM root_tables rt
    JOIN pg_catalog.pg_constraint con ON con.conrelid = rt.table_oid
    WHERE con.contype IN ('p', 'f', 'u', 'c')
      AND con.conparentid = 0
),
constraint_local_columns AS MATERIALIZED (
    SELECT
        tc.constraint_oid,
        array_agg(att.attname::text ORDER BY key_columns.ord) FILTER (WHERE att.attname IS NOT NULL) AS columns
    FROM table_constraints tc
    LEFT JOIN LATERAL unnest(tc.conkey) WITH ORDINALITY AS key_columns(attnum, ord) ON TRUE
    LEFT JOIN pg_catalog.pg_attribute att
      ON att.attrelid = tc.table_oid
     AND att.attnum = key_columns.attnum
    GROUP BY tc.constraint_oid
),
constraint_ref_columns AS MATERIALIZED (
    SELECT
        tc.constraint_oid,
        array_agg(att.attname::text ORDER BY key_columns.ord) FILTER (WHERE att.attname IS NOT NULL) AS columns
    FROM table_constraints tc
    LEFT JOIN LATERAL unnest(tc.confkey) WITH ORDINALITY AS key_columns(attnum, ord) ON TRUE
    LEFT JOIN pg_catalog.pg_attribute att
      ON att.attrelid = tc.confrelid
     AND att.attnum = key_columns.attnum
    GROUP BY tc.constraint_oid
),
constraints_meta AS MATERIALIZED (
    SELECT
        tc.table_oid,
        jsonb_agg(
            jsonb_build_object(
                'name', tc.conname,
                'kind', CASE tc.contype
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
            ORDER BY tc.conname
        ) AS constraints_json
    FROM table_constraints tc
    LEFT JOIN pg_catalog.pg_class ref_cls ON ref_cls.oid = tc.confrelid
    LEFT JOIN pg_catalog.pg_namespace ref_ns ON ref_ns.oid = ref_cls.relnamespace
    LEFT JOIN constraint_local_columns lcc ON lcc.constraint_oid = tc.constraint_oid
    LEFT JOIN constraint_ref_columns rcc ON rcc.constraint_oid = tc.constraint_oid
    GROUP BY tc.table_oid
),
indexes_meta AS MATERIALIZED (
    SELECT
        ri.rel_oid AS table_oid,
        jsonb_agg(
            jsonb_build_object(
                'name', ri.index_name,
                'columns', to_jsonb(ric.columns),
                'is_unique', ri.indisunique,
                'is_primary', ri.indisprimary,
                'is_valid', ri.indisvalid,
                'idx_scan', (ri.idx_scan + COALESCE(ir.idx_scan, 0))::bigint,
                'index_bytes', (ri.index_bytes + COALESCE(ir.index_bytes, 0))::bigint,
                'definition', pg_catalog.pg_get_indexdef(ri.index_oid),
                'predicate', ri.predicate
            )
            ORDER BY ri.index_name
        ) AS indexes_json
    FROM root_tables rt
    JOIN relation_indexes ri ON ri.rel_oid = rt.table_oid
    JOIN relation_index_columns ric ON ric.index_oid = ri.index_oid
    LEFT JOIN index_rollup ir ON ir.parent_index_oid = ri.index_oid
    GROUP BY ri.rel_oid
)
SELECT jsonb_build_object(
    'tables', COALESCE(
        jsonb_agg(
            jsonb_build_object(
                'schema', rt.schema_name,
                'name', rt.table_name,
                'row_estimate', tr.row_estimate,
                'dead_tuples', tr.dead_tuples,
                'table_bytes', tr.table_bytes,
                'index_bytes', tr.index_bytes,
                'seq_scan', tr.seq_scan,
                'idx_scan', tr.idx_scan,
                'n_tup_ins', tr.n_tup_ins,
                'n_tup_upd', tr.n_tup_upd,
                'n_tup_del', tr.n_tup_del,
                'last_autovacuum_ms', CASE
                    WHEN tr.last_autovacuum IS NULL THEN NULL
                    ELSE floor(EXTRACT(EPOCH FROM tr.last_autovacuum) * 1000)::bigint
                END,
                'partition_count', tr.partition_count,
                'columns', COALESCE(cm.columns_json, '[]'::jsonb),
                'constraints', COALESCE(ctm.constraints_json, '[]'::jsonb),
                'indexes', COALESCE(im.indexes_json, '[]'::jsonb)
            )
            ORDER BY rt.schema_name, rt.table_name
        ),
        '[]'::jsonb
    )
) AS snapshot
FROM root_tables rt
JOIN table_rollup tr ON tr.table_oid = rt.table_oid
LEFT JOIN columns_meta cm ON cm.table_oid = rt.table_oid
LEFT JOIN constraints_meta ctm ON ctm.table_oid = rt.table_oid
LEFT JOIN indexes_meta im ON im.table_oid = rt.table_oid
`
