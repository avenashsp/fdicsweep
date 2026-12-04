-- single pass, trigger mode replica
\set ON_ERROR_STOP on
\pset tuples_only on
\pset format unaligned
BEGIN;
SET LOCAL session_replication_role = replica;
CREATE TEMP TABLE _raw (_row_no bigint GENERATED ALWAYS AS IDENTITY, "id" text, "v" text, "n" text, "ref" text, "code" text) ON COMMIT DROP;
CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;
CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;
\copy _raw ("id", "v", "n", "ref", "code") FROM PROGRAM 'CMD' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
INSERT INTO _c SELECT 'raw|1', count(*) FROM _raw;
INSERT INTO _c SELECT 'lo|1', coalesce(min(_row_no), 0) FROM _raw;
INSERT INTO _rej SELECT _row_no, 'BAD_VALUE', array_to_string(bad, ', '), to_jsonb(x) - '_row_no' - 'bad' FROM (SELECT r.*, array_remove(ARRAY[CASE WHEN NOT pg_input_is_valid(NULLIF("id", ''), 'integer') THEN 'id' END, CASE WHEN NOT pg_input_is_valid(NULLIF("n", ''), 'numeric(10,2)') THEN 'n' END, CASE WHEN NOT pg_input_is_valid(NULLIF("ref", ''), 'integer') THEN 'ref' END, CASE WHEN NOT pg_input_is_valid(NULLIF("code", ''), 'character varying(5)') THEN 'code' END], NULL) AS bad FROM _raw r) x WHERE cardinality(bad) > 0;
CREATE TEMP TABLE _stg ON COMMIT DROP AS SELECT _row_no, NULLIF("id", '')::integer AS "id", "v"::text AS "v", NULLIF("n", '')::numeric(10,2) AS "n", NULLIF("ref", '')::integer AS "ref", NULLIF("code", '')::character varying(5) AS "code" FROM _raw r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.row_no = r._row_no);
TRUNCATE _raw;
ANALYZE _stg;
INSERT INTO _rej SELECT x._row_no, split_part(r, ':', 1), substr(r, strpos(r, ':') + 1), x.js FROM (SELECT s._row_no, to_jsonb(s) - '_row_no' AS js, array_remove(ARRAY[CASE WHEN "id" IS NULL THEN 'NOT_NULL:id' END, CASE WHEN ((n > 0)) IS FALSE THEN 'CHECK:ck_n' END], NULL) AS reasons FROM _stg s) x CROSS JOIN LATERAL unnest(x.reasons) AS r;
INSERT INTO _rej SELECT s._row_no, 'FK_MISSING', 'fk_ref -> s1.parent(id)', to_jsonb(s) - '_row_no' FROM _stg s WHERE s."ref" IS NOT NULL AND NOT EXISTS (SELECT 1 FROM s1.parent p WHERE p."id" = s."ref");
DELETE FROM _stg s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);
WITH d AS (DELETE FROM _stg s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "id" ORDER BY _row_no DESC) AS rn FROM _stg WHERE "id" IS NOT NULL) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', 'key t_pkey (id)', js FROM d;
WITH d AS (DELETE FROM _stg s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "code" ORDER BY _row_no DESC) AS rn FROM _stg WHERE "code" IS NOT NULL) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', 'key uq_code (code)', js FROM d;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_seqscan = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
INSERT INTO _rej SELECT s._row_no, 'ALT_KEY_CONFLICT', 'key uq_code (code) is used by another row', to_jsonb(s) - '_row_no' FROM _stg s JOIN "s1"."t" t ON t."code" = s."code" WHERE (t."id") IS DISTINCT FROM (s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
SET LOCAL enable_seqscan TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
DELETE FROM _stg s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);
INSERT INTO _c SELECT 'rejected|1', count(DISTINCT row_no) FROM _rej WHERE reason <> 'DUP_IN_FILE' AND row_no >= (SELECT n FROM _c WHERE k = 'lo|1');
INSERT INTO _c SELECT 'dup|1', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE' AND row_no >= (SELECT n FROM _c WHERE k = 'lo|1');
INSERT INTO _c SELECT 'staged|1', count(*) FROM _stg;
SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;
SELECT '@@REJ_BEGIN@@';
SELECT '@@REJ_SUMMARY@@' || json_build_object('reason', reason, 'detail', detail, 'n', n) FROM (SELECT reason, detail, count(*) AS n FROM _rej GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 200) g;
SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000) a;
SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 200) a;
DO $$ DECLARE n bigint; msg text; BEGIN SELECT coalesce(sum(c.n), 0) INTO n FROM _c c WHERE split_part(c.k, '|', 1) = 'rejected'; IF n >= 5 THEN SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) f; RAISE EXCEPTION 'Too many rejected rows: % (limit 5). First: %', n, msg; END IF; END $$;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_seqscan = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
CREATE TEMP TABLE _existing ON COMMIT DROP AS SELECT s."id" FROM _stg s  WHERE EXISTS (SELECT 1 FROM "s1"."t" t WHERE t."id" = s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
SET LOCAL enable_seqscan TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
WITH ins AS (INSERT INTO "s1"."t" AS t ("id", "v", "n", "ref", "code") SELECT "id", "v", "n", "ref", "code" FROM _stg AS s  ON CONFLICT ("id") DO UPDATE SET "v" = EXCLUDED."v", "n" = EXCLUDED."n", "ref" = EXCLUDED."ref", "code" = EXCLUDED."code", "modifieddate" = CURRENT_TIMESTAMP WHERE (t."v", t."n", t."ref", t."code") IS DISTINCT FROM (EXCLUDED."v", EXCLUDED."n", EXCLUDED."ref", EXCLUDED."code") RETURNING "id"), x AS (SELECT count(*) AS tot, count(e."id") AS upd FROM ins i LEFT JOIN _existing e ON i."id" = e."id") INSERT INTO _c SELECT 'inserted|1', tot - upd FROM x UNION ALL SELECT 'updated|1', upd FROM x;
DROP TABLE _existing;
INSERT INTO _c SELECT 'unchanged|1', (SELECT n FROM _c WHERE k = 'staged|1') - (SELECT sum(n) FROM _c WHERE k IN ('inserted|1', 'updated|1'));
DROP TABLE _stg;
DO $$ DECLARE raw_n bigint; acc bigint; BEGIN SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for (inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;
SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;
DELETE FROM sweep_ctl.load_rejects WHERE uri = 's3://b/f.csv.gz' AND target_schema = 's1' AND target_table = 't';
INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 's3://b/f.csv.gz', 's1', 't', row_no, reason, detail, row_data, 'LOADED' FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' UNION ALL (SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000)) z;
LOG;
COMMIT;

-- single pass, trigger mode disable
\set ON_ERROR_STOP on
\pset tuples_only on
\pset format unaligned
BEGIN;
ALTER TABLE "s1"."t" DISABLE TRIGGER "trg_a";
CREATE TEMP TABLE _raw (_row_no bigint GENERATED ALWAYS AS IDENTITY, "id" text, "v" text, "n" text, "ref" text, "code" text) ON COMMIT DROP;
CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;
CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;
\copy _raw ("id", "v", "n", "ref", "code") FROM PROGRAM 'CMD' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
INSERT INTO _c SELECT 'raw|1', count(*) FROM _raw;
INSERT INTO _c SELECT 'lo|1', coalesce(min(_row_no), 0) FROM _raw;
INSERT INTO _rej SELECT _row_no, 'BAD_VALUE', array_to_string(bad, ', '), to_jsonb(x) - '_row_no' - 'bad' FROM (SELECT r.*, array_remove(ARRAY[CASE WHEN NOT pg_input_is_valid(NULLIF("id", ''), 'integer') THEN 'id' END, CASE WHEN NOT pg_input_is_valid(NULLIF("n", ''), 'numeric(10,2)') THEN 'n' END, CASE WHEN NOT pg_input_is_valid(NULLIF("ref", ''), 'integer') THEN 'ref' END, CASE WHEN NOT pg_input_is_valid(NULLIF("code", ''), 'character varying(5)') THEN 'code' END], NULL) AS bad FROM _raw r) x WHERE cardinality(bad) > 0;
CREATE TEMP TABLE _stg ON COMMIT DROP AS SELECT _row_no, NULLIF("id", '')::integer AS "id", "v"::text AS "v", NULLIF("n", '')::numeric(10,2) AS "n", NULLIF("ref", '')::integer AS "ref", NULLIF("code", '')::character varying(5) AS "code" FROM _raw r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.row_no = r._row_no);
TRUNCATE _raw;
ANALYZE _stg;
INSERT INTO _rej SELECT x._row_no, split_part(r, ':', 1), substr(r, strpos(r, ':') + 1), x.js FROM (SELECT s._row_no, to_jsonb(s) - '_row_no' AS js, array_remove(ARRAY[CASE WHEN "id" IS NULL THEN 'NOT_NULL:id' END, CASE WHEN ((n > 0)) IS FALSE THEN 'CHECK:ck_n' END], NULL) AS reasons FROM _stg s) x CROSS JOIN LATERAL unnest(x.reasons) AS r;
INSERT INTO _rej SELECT s._row_no, 'FK_MISSING', 'fk_ref -> s1.parent(id)', to_jsonb(s) - '_row_no' FROM _stg s WHERE s."ref" IS NOT NULL AND NOT EXISTS (SELECT 1 FROM s1.parent p WHERE p."id" = s."ref");
DELETE FROM _stg s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);
WITH d AS (DELETE FROM _stg s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "id" ORDER BY _row_no DESC) AS rn FROM _stg WHERE "id" IS NOT NULL) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', 'key t_pkey (id)', js FROM d;
WITH d AS (DELETE FROM _stg s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "code" ORDER BY _row_no DESC) AS rn FROM _stg WHERE "code" IS NOT NULL) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', 'key uq_code (code)', js FROM d;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_seqscan = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
INSERT INTO _rej SELECT s._row_no, 'ALT_KEY_CONFLICT', 'key uq_code (code) is used by another row', to_jsonb(s) - '_row_no' FROM _stg s JOIN "s1"."t" t ON t."code" = s."code" WHERE (t."id") IS DISTINCT FROM (s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
SET LOCAL enable_seqscan TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
DELETE FROM _stg s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);
INSERT INTO _c SELECT 'rejected|1', count(DISTINCT row_no) FROM _rej WHERE reason <> 'DUP_IN_FILE' AND row_no >= (SELECT n FROM _c WHERE k = 'lo|1');
INSERT INTO _c SELECT 'dup|1', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE' AND row_no >= (SELECT n FROM _c WHERE k = 'lo|1');
INSERT INTO _c SELECT 'staged|1', count(*) FROM _stg;
SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;
SELECT '@@REJ_BEGIN@@';
SELECT '@@REJ_SUMMARY@@' || json_build_object('reason', reason, 'detail', detail, 'n', n) FROM (SELECT reason, detail, count(*) AS n FROM _rej GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 200) g;
SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000) a;
SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 200) a;
DO $$ DECLARE n bigint; msg text; BEGIN SELECT coalesce(sum(c.n), 0) INTO n FROM _c c WHERE split_part(c.k, '|', 1) = 'rejected'; IF n >= 5 THEN SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) f; RAISE EXCEPTION 'Too many rejected rows: % (limit 5). First: %', n, msg; END IF; END $$;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_seqscan = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
CREATE TEMP TABLE _existing ON COMMIT DROP AS SELECT s."id" FROM _stg s  WHERE EXISTS (SELECT 1 FROM "s1"."t" t WHERE t."id" = s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
SET LOCAL enable_seqscan TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
WITH ins AS (INSERT INTO "s1"."t" AS t ("id", "v", "n", "ref", "code") SELECT "id", "v", "n", "ref", "code" FROM _stg AS s  ON CONFLICT ("id") DO UPDATE SET "v" = EXCLUDED."v", "n" = EXCLUDED."n", "ref" = EXCLUDED."ref", "code" = EXCLUDED."code", "modifieddate" = CURRENT_TIMESTAMP WHERE (t."v", t."n", t."ref", t."code") IS DISTINCT FROM (EXCLUDED."v", EXCLUDED."n", EXCLUDED."ref", EXCLUDED."code") RETURNING "id"), x AS (SELECT count(*) AS tot, count(e."id") AS upd FROM ins i LEFT JOIN _existing e ON i."id" = e."id") INSERT INTO _c SELECT 'inserted|1', tot - upd FROM x UNION ALL SELECT 'updated|1', upd FROM x;
DROP TABLE _existing;
INSERT INTO _c SELECT 'unchanged|1', (SELECT n FROM _c WHERE k = 'staged|1') - (SELECT sum(n) FROM _c WHERE k IN ('inserted|1', 'updated|1'));
DROP TABLE _stg;
DO $$ DECLARE raw_n bigint; acc bigint; BEGIN SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for (inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;
SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;
DELETE FROM sweep_ctl.load_rejects WHERE uri = 's3://b/f.csv.gz' AND target_schema = 's1' AND target_table = 't';
INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 's3://b/f.csv.gz', 's1', 't', row_no, reason, detail, row_data, 'LOADED' FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' UNION ALL (SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000)) z;
ALTER TABLE "s1"."t" ENABLE TRIGGER "trg_a";
LOG;
COMMIT;

-- chunked pieces
\set ON_ERROR_STOP on
\pset tuples_only on
\pset format unaligned
BEGIN;
SET LOCAL session_replication_role = replica;
CREATE TEMP TABLE _raw (_row_no bigint GENERATED ALWAYS AS IDENTITY, "id" text, "v" text, "n" text, "ref" text, "code" text) ON COMMIT DROP;
CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;
CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;

\copy _raw ("id", "v", "n", "ref", "code") FROM STDIN WITH (FORMAT csv, HEADER false, ENCODING 'UTF8');

INSERT INTO _c SELECT 'raw|2', count(*) FROM _raw;
INSERT INTO _c SELECT 'lo|2', coalesce(min(_row_no), 0) FROM _raw;
INSERT INTO _rej SELECT _row_no, 'BAD_VALUE', array_to_string(bad, ', '), to_jsonb(x) - '_row_no' - 'bad' FROM (SELECT r.*, array_remove(ARRAY[CASE WHEN NOT pg_input_is_valid(NULLIF("id", ''), 'integer') THEN 'id' END, CASE WHEN NOT pg_input_is_valid(NULLIF("n", ''), 'numeric(10,2)') THEN 'n' END, CASE WHEN NOT pg_input_is_valid(NULLIF("ref", ''), 'integer') THEN 'ref' END, CASE WHEN NOT pg_input_is_valid(NULLIF("code", ''), 'character varying(5)') THEN 'code' END], NULL) AS bad FROM _raw r) x WHERE cardinality(bad) > 0;
CREATE TEMP TABLE _stg ON COMMIT DROP AS SELECT _row_no, NULLIF("id", '')::integer AS "id", "v"::text AS "v", NULLIF("n", '')::numeric(10,2) AS "n", NULLIF("ref", '')::integer AS "ref", NULLIF("code", '')::character varying(5) AS "code" FROM _raw r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.row_no = r._row_no);
TRUNCATE _raw;
ANALYZE _stg;
INSERT INTO _rej SELECT x._row_no, split_part(r, ':', 1), substr(r, strpos(r, ':') + 1), x.js FROM (SELECT s._row_no, to_jsonb(s) - '_row_no' AS js, array_remove(ARRAY[CASE WHEN "id" IS NULL THEN 'NOT_NULL:id' END, CASE WHEN ((n > 0)) IS FALSE THEN 'CHECK:ck_n' END], NULL) AS reasons FROM _stg s) x CROSS JOIN LATERAL unnest(x.reasons) AS r;
INSERT INTO _rej SELECT s._row_no, 'FK_MISSING', 'fk_ref -> s1.parent(id)', to_jsonb(s) - '_row_no' FROM _stg s WHERE s."ref" IS NOT NULL AND NOT EXISTS (SELECT 1 FROM s1.parent p WHERE p."id" = s."ref");
DELETE FROM _stg s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);
WITH d AS (DELETE FROM _stg s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "id" ORDER BY _row_no DESC) AS rn FROM _stg WHERE "id" IS NOT NULL) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', 'key t_pkey (id)', js FROM d;
WITH d AS (DELETE FROM _stg s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY "code" ORDER BY _row_no DESC) AS rn FROM _stg WHERE "code" IS NOT NULL) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', 'key uq_code (code)', js FROM d;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_seqscan = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
INSERT INTO _rej SELECT s._row_no, 'ALT_KEY_CONFLICT', 'key uq_code (code) is used by another row', to_jsonb(s) - '_row_no' FROM _stg s JOIN "s1"."t" t ON t."code" = s."code" WHERE (t."id") IS DISTINCT FROM (s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
SET LOCAL enable_seqscan TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
DELETE FROM _stg s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);
INSERT INTO _c SELECT 'rejected|2', count(DISTINCT row_no) FROM _rej WHERE reason <> 'DUP_IN_FILE' AND row_no >= (SELECT n FROM _c WHERE k = 'lo|2');
INSERT INTO _c SELECT 'dup|2', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE' AND row_no >= (SELECT n FROM _c WHERE k = 'lo|2');
INSERT INTO _c SELECT 'staged|2', count(*) FROM _stg;
SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;
SELECT '@@REJ_BEGIN@@';
SELECT '@@REJ_SUMMARY@@' || json_build_object('reason', reason, 'detail', detail, 'n', n) FROM (SELECT reason, detail, count(*) AS n FROM _rej GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 200) g;
SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000) a;
SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 200) a;
DO $$ DECLARE n bigint; msg text; BEGIN SELECT coalesce(sum(c.n), 0) INTO n FROM _c c WHERE split_part(c.k, '|', 1) = 'rejected'; IF n >= 5 THEN SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) f; RAISE EXCEPTION 'Too many rejected rows: % (limit 5). First: %', n, msg; END IF; END $$;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
SET LOCAL enable_seqscan = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
CREATE TEMP TABLE _existing ON COMMIT DROP AS SELECT s."id" FROM _stg s  WHERE EXISTS (SELECT 1 FROM "s1"."t" t WHERE t."id" = s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
SET LOCAL enable_seqscan TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
WITH ins AS (INSERT INTO "s1"."t" AS t ("id", "v", "n", "ref", "code") SELECT "id", "v", "n", "ref", "code" FROM _stg AS s  ON CONFLICT ("id") DO UPDATE SET "v" = EXCLUDED."v", "n" = EXCLUDED."n", "ref" = EXCLUDED."ref", "code" = EXCLUDED."code", "modifieddate" = CURRENT_TIMESTAMP WHERE (t."v", t."n", t."ref", t."code") IS DISTINCT FROM (EXCLUDED."v", EXCLUDED."n", EXCLUDED."ref", EXCLUDED."code") RETURNING "id"), x AS (SELECT count(*) AS tot, count(e."id") AS upd FROM ins i LEFT JOIN _existing e ON i."id" = e."id") INSERT INTO _c SELECT 'inserted|2', tot - upd FROM x UNION ALL SELECT 'updated|2', upd FROM x;
DROP TABLE _existing;
INSERT INTO _c SELECT 'unchanged|2', (SELECT n FROM _c WHERE k = 'staged|2') - (SELECT sum(n) FROM _c WHERE k IN ('inserted|2', 'updated|2'));
DROP TABLE _stg;

DO $$ DECLARE raw_n bigint; acc bigint; BEGIN SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for (inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;
SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn FROM _c WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;
DELETE FROM sweep_ctl.load_rejects WHERE uri = 's3://b/f.csv.gz' AND target_schema = 's1' AND target_table = 't';
INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 's3://b/f.csv.gz', 's1', 't', row_no, reason, detail, row_data, 'LOADED' FROM (SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' UNION ALL (SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000)) z;
LOG;
COMMIT;

-- fast
\set ON_ERROR_STOP on
BEGIN;
SET LOCAL session_replication_role = replica;
\copy "s1"."t" ("id", "v", "n", "ref", "code") FROM PROGRAM 'CMD' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');
LOG;
COMMIT;
