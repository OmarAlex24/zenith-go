/* zenith:schema-snapshot */
SELECT COALESCE(jsonb_agg(jsonb_build_object('schema', hypertable_schema::text, 'name', hypertable_name::text)), '[]'::jsonb) AS hypertables
FROM timescaledb_information.hypertables
