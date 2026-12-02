\set ON_ERROR_STOP on
\pset tuples_only on
\pset format unaligned
BEGIN;

CREATE FUNCTION pg_temp.sw_blank(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT t IS NULL OR lower(btrim(t, E' \t\r\n')) IN ('', 'nan', 'none', 'null') $f$;
CREATE FUNCTION pg_temp.sw_nines(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT btrim(t, E' \t\r\n') ~ '^9+$' OR btrim(t, E' \t\r\n') ~ '^9{4}[-_]9{2}[-_]9{2}$' $f$;
CREATE FUNCTION pg_temp.sw_sent(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT pg_temp.sw_blank(t) OR pg_temp.sw_nines(t) OR btrim(t, E' \t\r\n') ~ '^0+$' OR btrim(t, E' \t\r\n') ~ '^0{4}[-_]0{2}[-_]0{2}$' $f$;
CREATE FUNCTION pg_temp.sw_dsent(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT regexp_replace(t, '\D', '', 'g') <> '' AND (regexp_replace(t, '\D', '', 'g') ~ '^0+$' OR regexp_replace(t, '\D', '', 'g') ~ '^9+$') $f$;
CREATE FUNCTION pg_temp.sw_iso(t text, fmt text) RETURNS text LANGUAGE sql IMMUTABLE AS
  $f$ SELECT CASE fmt
    WHEN 'CYYMMDD' THEN CASE WHEN t ~ '^[01]\d{6}$' THEN (1900 + 100 * substr(t, 1, 1)::int + substr(t, 2, 2)::int)::text || '-' || substr(t, 4, 2) || '-' || substr(t, 6, 2) END
    WHEN 'YYYYDDD' THEN CASE WHEN t ~ '^\d{7}$' AND substr(t, 1, 4)::int BETWEEN 1000 AND 9998 AND substr(t, 5, 3)::int BETWEEN 1 AND 366
        AND extract(year FROM make_date(substr(t, 1, 4)::int, 1, 1) + (substr(t, 5, 3)::int - 1)) = substr(t, 1, 4)::int
        THEN (make_date(substr(t, 1, 4)::int, 1, 1) + (substr(t, 5, 3)::int - 1))::text END
    WHEN 'YYYYMMDD' THEN CASE WHEN t ~ '^\d{8}$' THEN substr(t, 1, 4) || '-' || substr(t, 5, 2) || '-' || substr(t, 7, 2) END
    WHEN 'YYMMDD' THEN CASE WHEN t ~ '^\d{6}$' THEN (CASE WHEN substr(t, 1, 2)::int < 50 THEN 2000 ELSE 1900 END + substr(t, 1, 2)::int)::text || '-' || substr(t, 3, 2) || '-' || substr(t, 5, 2) END
    WHEN 'YYYY_MM_DD' THEN CASE WHEN t ~ '^\d{4}_\d{2}_\d{2}$' THEN replace(t, '_', '-') END
    WHEN 'YYYY-MM-DD' THEN CASE WHEN t ~ '^\d{4}-\d{2}-\d{2}$' THEN t END
    WHEN 'YYYY/MM/DD' THEN CASE WHEN t ~ '^\d{4}/\d{2}/\d{2}$' THEN replace(t, '/', '-') END
    WHEN 'MM/DD/YYYY' THEN CASE WHEN t ~ '^\d{2}/\d{2}/\d{4}$' THEN substr(t, 7, 4) || '-' || substr(t, 1, 2) || '-' || substr(t, 4, 2) END
    WHEN 'ISO_TS' THEN CASE WHEN t ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?$' THEN replace(t, 'T', ' ') END
    WHEN 'ISO_ANY' THEN CASE WHEN t ~ '^\d{4}-\d{2}-\d{2}$' THEN t WHEN t ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?$' THEN replace(t, 'T', ' ') END
  END $f$;
CREATE FUNCTION pg_temp.sw_ts_ok(t text, fmt text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT COALESCE(pg_input_is_valid(pg_temp.sw_iso(t, fmt), 'timestamp'), false) $f$;
CREATE FUNCTION pg_temp.sw_last3(t text) RETURNS text LANGUAGE sql IMMUTABLE AS
  $f$ SELECT CASE WHEN length(d) >= 3 THEN right(d, 3) ELSE lpad(d, 3, '0') END FROM (SELECT (regexp_match(split_part(btrim(t, E' \t\r\n'), '.', 1), '(\d+)\D*$'))[1] AS d) x $f$;
CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;
CREATE TEMP TABLE _rej (f int, dest text, row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;
CREATE INDEX ON _rej (f, row_no);
CREATE TEMP TABLE _route (last3 text PRIMARY KEY, schema text NOT NULL) ON COMMIT DROP;
INSERT INTO _route VALUES ('104', 'bss01104');
CREATE TEMP TABLE _raw1 (_row_no bigint GENERATED ALWAYS AS IDENTITY, "id" text, "v" text) ON COMMIT DROP;
\copy _raw1 ("id", "v") FROM PROGRAM 'cat x' WITH (FORMAT csv, HEADER true, DELIMITER ',', ENCODING 'UTF8');
INSERT INTO _c SELECT 'raw|1', count(*) FROM _raw1;
INSERT INTO _rej SELECT 1, x._dest, x._row_no, x._reason, x._detail, to_jsonb(x) - '_row_no' - '_reason' - '_detail' - '_dest' FROM (SELECT r.*, 'bcs' AS _dest, CASE WHEN pg_temp.sw_sent(r."id") AND pg_temp.sw_sent(r."v") THEN 'ALL_NULL' WHEN pg_temp.sw_blank(r."id") THEN 'PK_BLANK' WHEN pg_temp.sw_nines(r."id") THEN 'PK_SENTINEL' END AS _reason, CASE WHEN pg_temp.sw_sent(r."id") AND pg_temp.sw_sent(r."v") THEN 'All columns of the record are empty, blank or placeholder (0s / 9s) values' WHEN pg_temp.sw_blank(r."id") THEN array_to_string(ARRAY[CASE WHEN pg_temp.sw_blank(r."id") THEN 'PK column id is NULL / empty / blank' END], '; ') WHEN pg_temp.sw_nines(r."id") THEN array_to_string(ARRAY[CASE WHEN pg_temp.sw_nines(r."id") THEN 'PK column id contains sentinel value ' || btrim(r."id") END], '; ') END AS _detail FROM _raw1 r) x WHERE x._reason IS NOT NULL;
INSERT INTO _rej SELECT 1, x._dest, x._row_no, 'BAD_VALUE', array_to_string(x.bad, '; '), to_jsonb(x) - '_row_no' - 'bad' - '_dest' FROM (SELECT r.*, 'bcs' AS _dest, array_remove(ARRAY[CASE WHEN NOT pg_input_is_valid(NULLIF(btrim(r."id", E' \t\r\n'), ''), 'integer') THEN 'id = ' || quote_literal(left(r."id", 100)) END], NULL) AS bad FROM _raw1 r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = 1 AND b.row_no = r._row_no)) x WHERE cardinality(x.bad) > 0;
CREATE TEMP TABLE _s1 ON COMMIT DROP AS SELECT r._row_no, 'bcs' AS _dest, NULLIF(btrim(r."id", E' \t\r\n'), '')::integer AS "id", NULLIF(btrim(r."v", E' \t\r\n'), '')::text AS "v" FROM _raw1 r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = 1 AND b.row_no = r._row_no);
DROP TABLE _raw1;
WITH d AS (DELETE FROM _s1 s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER (PARTITION BY _dest, "id" ORDER BY _row_no DESC) AS rn FROM _s1) w WHERE rn > 1) l WHERE s._row_no = l._row_no RETURNING s._row_no, s._dest, to_jsonb(s) - '_row_no' - '_dest' AS js) INSERT INTO _rej SELECT 1, _dest, _row_no, 'DUP_IN_FILE', 'key (id)', js FROM d;
INSERT INTO _c SELECT 'rejected|1', count(DISTINCT row_no) FROM _rej WHERE f = 1 AND reason <> 'DUP_IN_FILE';
INSERT INTO _c SELECT 'dup|1', count(DISTINCT row_no) FROM _rej WHERE f = 1 AND reason = 'DUP_IN_FILE';
INSERT INTO _c SELECT 'staged|1|bcs', count(*) FROM _s1 WHERE _dest = 'bcs';
SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;
SELECT '@@REJ_SUMMARY@@' || json_build_object('f', f, 'reason', reason, 'detail', d, 'n', n) FROM (SELECT f, reason, min(detail) AS d, count(*) AS n FROM _rej GROUP BY f, reason ORDER BY f, n DESC LIMIT 2000) g;
SELECT '@@REJ_ROW@@' || json_build_object('f', f, 'dest', dest, 'row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT *, row_number() OVER (PARTITION BY f ORDER BY row_no) AS rn FROM _rej WHERE reason <> 'DUP_IN_FILE') a WHERE rn <= 1000;
SELECT '@@REJ_ROW@@' || json_build_object('f', f, 'dest', dest, 'row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT *, row_number() OVER (PARTITION BY f ORDER BY row_no) AS rn FROM _rej WHERE reason = 'DUP_IN_FILE') a WHERE rn <= 200;
DO $$ DECLARE r record; msg text; BEGIN FOR r IN SELECT v.i, v.name, c.n FROM (VALUES (1, 'f1.csv')) AS v(i, name) JOIN _c c ON c.k = 'rejected|' || v.i LOOP IF r.n >= 5 THEN SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg FROM (SELECT * FROM _rej WHERE f = r.i AND reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) z; RAISE EXCEPTION 'Too many rejected rows in %: % (limit 5). First: %', r.name, r.n, msg; END IF; END LOOP; END $$;
SET LOCAL enable_hashjoin = off;
SET LOCAL enable_mergejoin = off;
DO $$ BEGIN PERFORM set_config('sweep.saved_temp_file_limit', current_setting('temp_file_limit'), true); PERFORM set_config('temp_file_limit', '104857600', true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
CREATE TEMP TABLE _ex1 ON COMMIT DROP AS SELECT s."id" FROM _s1 s WHERE s._dest = 'bcs' AND EXISTS (SELECT 1 FROM "bcs"."t" t WHERE t."id" = s."id");
SET LOCAL enable_hashjoin TO DEFAULT;
SET LOCAL enable_mergejoin TO DEFAULT;
DO $$ BEGIN PERFORM set_config('temp_file_limit', coalesce(nullif(current_setting('sweep.saved_temp_file_limit', true), ''), '-1'), true); EXCEPTION WHEN OTHERS THEN NULL; END $$;
WITH ins AS (INSERT INTO "bcs"."t" AS t ("id", "v") SELECT "id", "v" FROM _s1 AS s WHERE s._dest = 'bcs' ON CONFLICT ("id") DO UPDATE SET "v" = EXCLUDED."v" WHERE (t."v") IS DISTINCT FROM (EXCLUDED."v") RETURNING "id"), x AS (SELECT count(*) AS tot, count(e."id") AS upd FROM ins i LEFT JOIN _ex1 e ON i."id" = e."id") INSERT INTO _c SELECT 'inserted|1|bcs', tot - upd FROM x UNION ALL SELECT 'updated|1|bcs', upd FROM x;
DROP TABLE _ex1;
INSERT INTO _c SELECT 'unchanged|1|bcs', (SELECT n FROM _c WHERE k = 'staged|1|bcs') - (SELECT sum(n) FROM _c WHERE k IN ('inserted|1|bcs', 'updated|1|bcs'));
DO $$ DECLARE raw_n bigint; acc bigint; BEGIN SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for (inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;
SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;
DELETE FROM sweep_ctl.load_rejects WHERE uri = 's3://b/f1.csv' AND target_table = 't';
INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 's3://b/f1.csv', dest, 't', row_no, reason, detail, row_data, 'LOADED' FROM (SELECT * FROM _rej WHERE f = 1 AND reason <> 'DUP_IN_FILE' UNION ALL (SELECT * FROM _rej WHERE f = 1 AND reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000)) z;
DELETE FROM sweep_ctl.load_log WHERE uri = 's3://b/f1.csv' OR starts_with(uri, 's3://b/f1.csv#');
INSERT INTO sweep_ctl.load_log (uri, target_schema, target_table, size_bytes, loaded_rows, seconds, worker_id, status, message, s3_last_modified, s3_etag, s3_size, loaded_at) SELECT 's3://b/f1.csv#' || d, d, 't', 1, n, 0, 1, 'SUCCESS', 'm', NULL, NULL, NULL, now() FROM (SELECT d, n FROM (SELECT split_part(k, '|', 3) AS d, sum(n) AS n FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged') AND split_part(k, '|', 2) = '1' GROUP BY 1) a WHERE n > 0 UNION ALL SELECT 'bcs', 0 WHERE NOT EXISTS (SELECT 1 FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged') AND split_part(k, '|', 2) = '1' AND n > 0)) z;
COMMIT;

-- keyless
\set ON_ERROR_STOP on
\pset tuples_only on
\pset format unaligned
BEGIN;

CREATE FUNCTION pg_temp.sw_blank(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT t IS NULL OR lower(btrim(t, E' \t\r\n')) IN ('', 'nan', 'none', 'null') $f$;
CREATE FUNCTION pg_temp.sw_nines(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT btrim(t, E' \t\r\n') ~ '^9+$' OR btrim(t, E' \t\r\n') ~ '^9{4}[-_]9{2}[-_]9{2}$' $f$;
CREATE FUNCTION pg_temp.sw_sent(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT pg_temp.sw_blank(t) OR pg_temp.sw_nines(t) OR btrim(t, E' \t\r\n') ~ '^0+$' OR btrim(t, E' \t\r\n') ~ '^0{4}[-_]0{2}[-_]0{2}$' $f$;
CREATE FUNCTION pg_temp.sw_dsent(t text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT regexp_replace(t, '\D', '', 'g') <> '' AND (regexp_replace(t, '\D', '', 'g') ~ '^0+$' OR regexp_replace(t, '\D', '', 'g') ~ '^9+$') $f$;
CREATE FUNCTION pg_temp.sw_iso(t text, fmt text) RETURNS text LANGUAGE sql IMMUTABLE AS
  $f$ SELECT CASE fmt
    WHEN 'CYYMMDD' THEN CASE WHEN t ~ '^[01]\d{6}$' THEN (1900 + 100 * substr(t, 1, 1)::int + substr(t, 2, 2)::int)::text || '-' || substr(t, 4, 2) || '-' || substr(t, 6, 2) END
    WHEN 'YYYYDDD' THEN CASE WHEN t ~ '^\d{7}$' AND substr(t, 1, 4)::int BETWEEN 1000 AND 9998 AND substr(t, 5, 3)::int BETWEEN 1 AND 366
        AND extract(year FROM make_date(substr(t, 1, 4)::int, 1, 1) + (substr(t, 5, 3)::int - 1)) = substr(t, 1, 4)::int
        THEN (make_date(substr(t, 1, 4)::int, 1, 1) + (substr(t, 5, 3)::int - 1))::text END
    WHEN 'YYYYMMDD' THEN CASE WHEN t ~ '^\d{8}$' THEN substr(t, 1, 4) || '-' || substr(t, 5, 2) || '-' || substr(t, 7, 2) END
    WHEN 'YYMMDD' THEN CASE WHEN t ~ '^\d{6}$' THEN (CASE WHEN substr(t, 1, 2)::int < 50 THEN 2000 ELSE 1900 END + substr(t, 1, 2)::int)::text || '-' || substr(t, 3, 2) || '-' || substr(t, 5, 2) END
    WHEN 'YYYY_MM_DD' THEN CASE WHEN t ~ '^\d{4}_\d{2}_\d{2}$' THEN replace(t, '_', '-') END
    WHEN 'YYYY-MM-DD' THEN CASE WHEN t ~ '^\d{4}-\d{2}-\d{2}$' THEN t END
    WHEN 'YYYY/MM/DD' THEN CASE WHEN t ~ '^\d{4}/\d{2}/\d{2}$' THEN replace(t, '/', '-') END
    WHEN 'MM/DD/YYYY' THEN CASE WHEN t ~ '^\d{2}/\d{2}/\d{4}$' THEN substr(t, 7, 4) || '-' || substr(t, 1, 2) || '-' || substr(t, 4, 2) END
    WHEN 'ISO_TS' THEN CASE WHEN t ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?$' THEN replace(t, 'T', ' ') END
    WHEN 'ISO_ANY' THEN CASE WHEN t ~ '^\d{4}-\d{2}-\d{2}$' THEN t WHEN t ~ '^\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?$' THEN replace(t, 'T', ' ') END
  END $f$;
CREATE FUNCTION pg_temp.sw_ts_ok(t text, fmt text) RETURNS boolean LANGUAGE sql IMMUTABLE AS
  $f$ SELECT COALESCE(pg_input_is_valid(pg_temp.sw_iso(t, fmt), 'timestamp'), false) $f$;
CREATE FUNCTION pg_temp.sw_last3(t text) RETURNS text LANGUAGE sql IMMUTABLE AS
  $f$ SELECT CASE WHEN length(d) >= 3 THEN right(d, 3) ELSE lpad(d, 3, '0') END FROM (SELECT (regexp_match(split_part(btrim(t, E' \t\r\n'), '.', 1), '(\d+)\D*$'))[1] AS d) x $f$;
CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;
CREATE TEMP TABLE _rej (f int, dest text, row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;
CREATE INDEX ON _rej (f, row_no);
CREATE TEMP TABLE _route (last3 text PRIMARY KEY, schema text NOT NULL) ON COMMIT DROP;
INSERT INTO _route VALUES ('104', 'bss01104');
CREATE TEMP TABLE _raw1 (_row_no bigint GENERATED ALWAYS AS IDENTITY, "id" text, "v" text) ON COMMIT DROP;
\copy _raw1 ("id", "v") FROM PROGRAM 'cat x' WITH (FORMAT csv, HEADER true, DELIMITER ',', ENCODING 'UTF8');
INSERT INTO _c SELECT 'raw|1', count(*) FROM _raw1;
INSERT INTO _rej SELECT 1, x._dest, x._row_no, 'BAD_VALUE', array_to_string(x.bad, '; '), to_jsonb(x) - '_row_no' - 'bad' - '_dest' FROM (SELECT r.*, 'bcs' AS _dest, array_remove(ARRAY[CASE WHEN NOT pg_input_is_valid(NULLIF(btrim(r."id", E' \t\r\n'), ''), 'integer') THEN 'id = ' || quote_literal(left(r."id", 100)) END], NULL) AS bad FROM _raw1 r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = 1 AND b.row_no = r._row_no)) x WHERE cardinality(x.bad) > 0;
CREATE TEMP TABLE _s1 ON COMMIT DROP AS SELECT r._row_no, 'bcs' AS _dest, NULLIF(btrim(r."id", E' \t\r\n'), '')::integer AS "id", NULLIF(btrim(r."v", E' \t\r\n'), '')::text AS "v" FROM _raw1 r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = 1 AND b.row_no = r._row_no);
DROP TABLE _raw1;
INSERT INTO _rej SELECT 1, s._dest, s._row_no, 'NOT_NULL', col, to_jsonb(s) - '_row_no' - '_dest' FROM _s1 s CROSS JOIN LATERAL unnest(array_remove(ARRAY[CASE WHEN s."id" IS NULL THEN 'id' END], NULL)) AS col;
DELETE FROM _s1 s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.f = 1 AND r.row_no = s._row_no);
INSERT INTO _c SELECT 'rejected|1', count(DISTINCT row_no) FROM _rej WHERE f = 1 AND reason <> 'DUP_IN_FILE';
INSERT INTO _c SELECT 'dup|1', count(DISTINCT row_no) FROM _rej WHERE f = 1 AND reason = 'DUP_IN_FILE';
INSERT INTO _c SELECT 'staged|1|bcs', count(*) FROM _s1 WHERE _dest = 'bcs';
CREATE TEMP TABLE _raw2 (_row_no bigint GENERATED ALWAYS AS IDENTITY, "id" text, "v" text) ON COMMIT DROP;
\copy _raw2 ("id", "v") FROM PROGRAM 'cat x' WITH (FORMAT csv, HEADER true, DELIMITER ',', ENCODING 'UTF8');
INSERT INTO _c SELECT 'raw|2', count(*) FROM _raw2;
INSERT INTO _rej SELECT 2, x._dest, x._row_no, 'BAD_VALUE', array_to_string(x.bad, '; '), to_jsonb(x) - '_row_no' - 'bad' - '_dest' FROM (SELECT r.*, 'bcs' AS _dest, array_remove(ARRAY[CASE WHEN NOT pg_input_is_valid(NULLIF(btrim(r."id", E' \t\r\n'), ''), 'integer') THEN 'id = ' || quote_literal(left(r."id", 100)) END], NULL) AS bad FROM _raw2 r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = 2 AND b.row_no = r._row_no)) x WHERE cardinality(x.bad) > 0;
CREATE TEMP TABLE _s2 ON COMMIT DROP AS SELECT r._row_no, 'bcs' AS _dest, NULLIF(btrim(r."id", E' \t\r\n'), '')::integer AS "id", NULLIF(btrim(r."v", E' \t\r\n'), '')::text AS "v" FROM _raw2 r WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.f = 2 AND b.row_no = r._row_no);
DROP TABLE _raw2;
INSERT INTO _rej SELECT 2, s._dest, s._row_no, 'NOT_NULL', col, to_jsonb(s) - '_row_no' - '_dest' FROM _s2 s CROSS JOIN LATERAL unnest(array_remove(ARRAY[CASE WHEN s."id" IS NULL THEN 'id' END], NULL)) AS col;
DELETE FROM _s2 s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.f = 2 AND r.row_no = s._row_no);
INSERT INTO _c SELECT 'rejected|2', count(DISTINCT row_no) FROM _rej WHERE f = 2 AND reason <> 'DUP_IN_FILE';
INSERT INTO _c SELECT 'dup|2', count(DISTINCT row_no) FROM _rej WHERE f = 2 AND reason = 'DUP_IN_FILE';
INSERT INTO _c SELECT 'staged|2|bcs', count(*) FROM _s2 WHERE _dest = 'bcs';
SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;
SELECT '@@REJ_SUMMARY@@' || json_build_object('f', f, 'reason', reason, 'detail', d, 'n', n) FROM (SELECT f, reason, min(detail) AS d, count(*) AS n FROM _rej GROUP BY f, reason ORDER BY f, n DESC LIMIT 2000) g;
SELECT '@@REJ_ROW@@' || json_build_object('f', f, 'dest', dest, 'row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT *, row_number() OVER (PARTITION BY f ORDER BY row_no) AS rn FROM _rej WHERE reason <> 'DUP_IN_FILE') a WHERE rn <= 1000;
SELECT '@@REJ_ROW@@' || json_build_object('f', f, 'dest', dest, 'row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) FROM (SELECT *, row_number() OVER (PARTITION BY f ORDER BY row_no) AS rn FROM _rej WHERE reason = 'DUP_IN_FILE') a WHERE rn <= 200;
DO $$ DECLARE r record; msg text; BEGIN FOR r IN SELECT v.i, v.name, c.n FROM (VALUES (1, 'f1.csv'), (2, 'f2.csv')) AS v(i, name) JOIN _c c ON c.k = 'rejected|' || v.i LOOP IF r.n >= 5 THEN SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg FROM (SELECT * FROM _rej WHERE f = r.i AND reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) z; RAISE EXCEPTION 'Too many rejected rows in %: % (limit 5). First: %', r.name, r.n, msg; END IF; END LOOP; END $$;
DO $$ BEGIN IF (SELECT coalesce(sum(n), 0) FROM _c WHERE split_part(k, '|', 1) = 'staged' AND split_part(k, '|', 3) = 'bcs') > 0 THEN TRUNCATE TABLE "bcs"."t"; END IF; END $$;
WITH ins AS (INSERT INTO "bcs"."t" AS t ("id", "v") SELECT "id", "v" FROM _s1 AS s WHERE s._dest = 'bcs' RETURNING 1) INSERT INTO _c SELECT 'inserted|1|bcs', count(*) FROM ins UNION ALL SELECT 'updated|1|bcs', 0;
INSERT INTO _c SELECT 'unchanged|1|bcs', (SELECT n FROM _c WHERE k = 'staged|1|bcs') - (SELECT sum(n) FROM _c WHERE k IN ('inserted|1|bcs', 'updated|1|bcs'));
WITH ins AS (INSERT INTO "bcs"."t" AS t ("id", "v") SELECT "id", "v" FROM _s2 AS s WHERE s._dest = 'bcs' RETURNING 1) INSERT INTO _c SELECT 'inserted|2|bcs', count(*) FROM ins UNION ALL SELECT 'updated|2|bcs', 0;
INSERT INTO _c SELECT 'unchanged|2|bcs', (SELECT n FROM _c WHERE k = 'staged|2|bcs') - (SELECT sum(n) FROM _c WHERE k IN ('inserted|2|bcs', 'updated|2|bcs'));
DO $$ DECLARE raw_n bigint; acc bigint; BEGIN SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for (inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;
SELECT '@@COUNTS@@' || json_object_agg(k, n) FROM _c;
DELETE FROM sweep_ctl.load_rejects WHERE uri = 's3://b/f1.csv' AND target_table = 't';
INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 's3://b/f1.csv', dest, 't', row_no, reason, detail, row_data, 'LOADED' FROM (SELECT * FROM _rej WHERE f = 1 AND reason <> 'DUP_IN_FILE' UNION ALL (SELECT * FROM _rej WHERE f = 1 AND reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000)) z;
DELETE FROM sweep_ctl.load_log WHERE uri = 's3://b/f1.csv' OR starts_with(uri, 's3://b/f1.csv#');
INSERT INTO sweep_ctl.load_log (uri, target_schema, target_table, size_bytes, loaded_rows, seconds, worker_id, status, message, s3_last_modified, s3_etag, s3_size, loaded_at) SELECT 's3://b/f1.csv#' || d, d, 't', 1, n, 0, 1, 'SUCCESS', 'm', NULL, NULL, NULL, now() FROM (SELECT d, n FROM (SELECT split_part(k, '|', 3) AS d, sum(n) AS n FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged') AND split_part(k, '|', 2) = '1' GROUP BY 1) a WHERE n > 0 UNION ALL SELECT 'bcs', 0 WHERE NOT EXISTS (SELECT 1 FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged') AND split_part(k, '|', 2) = '1' AND n > 0)) z;
DELETE FROM sweep_ctl.load_rejects WHERE uri = 's3://b/f2.csv' AND target_table = 't';
INSERT INTO sweep_ctl.load_rejects (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) SELECT 's3://b/f2.csv', dest, 't', row_no, reason, detail, row_data, 'LOADED' FROM (SELECT * FROM _rej WHERE f = 2 AND reason <> 'DUP_IN_FILE' UNION ALL (SELECT * FROM _rej WHERE f = 2 AND reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT 1000)) z;
DELETE FROM sweep_ctl.load_log WHERE uri = 's3://b/f2.csv' OR starts_with(uri, 's3://b/f2.csv#');
INSERT INTO sweep_ctl.load_log (uri, target_schema, target_table, size_bytes, loaded_rows, seconds, worker_id, status, message, s3_last_modified, s3_etag, s3_size, loaded_at) SELECT 's3://b/f2.csv#' || d, d, 't', 1, n, 0, 1, 'SUCCESS', 'm', NULL, NULL, NULL, now() FROM (SELECT d, n FROM (SELECT split_part(k, '|', 3) AS d, sum(n) AS n FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged') AND split_part(k, '|', 2) = '2' GROUP BY 1) a WHERE n > 0 UNION ALL SELECT 'bcs', 0 WHERE NOT EXISTS (SELECT 1 FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged') AND split_part(k, '|', 2) = '2' AND n > 0)) z;
COMMIT;
