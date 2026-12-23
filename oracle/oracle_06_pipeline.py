#!/usr/bin/env python3
"""
oracle/oracle_06_pipeline.py - SQL pipeline of the Oracle Step 06 loader (one transaction per file).

Every file takes the same path, whatever the table looks like (the source is a relational database, so its
rows can break the same rules everywhere):

    BEGIN
      triggers off for this transaction only (session_replication_role = replica, or DISABLE TRIGGER fallback)
      \\copy the file into an all-text staging table (identity column = record number)
      validate values with pg_input_is_valid (PostgreSQL 16+)           -> BAD_VALUE
      typed staging table WITHOUT NOT NULL / CHECK / defaults
      NOT NULL and CHECK constraints evaluated on the staged rows       -> NOT_NULL / CHECK
      foreign keys checked against the parent tables                    -> FK_MISSING
      duplicates inside the file on the primary key AND every alternate unique key (last row wins)
                                                                        -> DUP_IN_FILE (not a failure)
      rows that collide on an alternate key with a different existing row -> ALT_KEY_CONFLICT
      too many real rejects? -> the file fails and the whole transaction rolls back
      INSERT ... ON CONFLICT (primary or first unique key) DO UPDATE
      row-count check: read = inserted + updated + unchanged + rejected + duplicates, else roll back
      rejected rows -> sweep_ctl.load_rejects, load_log row, triggers back on, COMMIT
    END

Rejected rows never fail the file unless their number reaches `max_rejects` (default 0 = never).
`fast_bulk` uses a direct COPY for a bare table (no keys, FK, CHECK, indexes or triggers; it may already hold rows)
with no bad-row isolation.
"""
from sweep_common import LOAD_LOG_TABLE, lit, q
from sweep_loadpipe import (  # re-exported: the Oracle loader and its tests import these from here
    MAX_DUP_ROWS_PRINTED, MAX_REJECT_ROWS_PRINTED, REJECT_TABLE, REJECT_TABLE_DDL, TEXT_TYPES, _cmp,
    StageNames, probe_guard_begin, probe_guard_end, ensure_reject_table, load_table_meta, parse_output, persist_failed_file_rejects, probe_trigger_mode, upsert_statements,
)
from sweep_s3meta import meta_sql_values

__all__ = [
    "MAX_DUP_ROWS_PRINTED", "MAX_REJECT_ROWS_PRINTED", "REJECT_TABLE", "REJECT_TABLE_DDL", "TEXT_TYPES", "_cmp",
    "StageNames", "probe_guard_begin", "probe_guard_end", "probe_notes", "ensure_reject_table", "load_table_meta", "parse_output", "persist_failed_file_rejects", "probe_trigger_mode", "upsert_statements",
    "build_fast_script", "build_staged_script", "fast_bulk_blockers", "has_constraints", "staged_prologue", "staged_chunk", "staged_validate",
    "counts_echo", "rejects_echo", "max_rejects_sql", "mark_sql", "plan_notice_sql", "MARK_SQL",
    "staged_epilogue", "copy_from_stdin", "load_log_insert", "load_table_meta", "plan_load",
]

# -----------------------------------------------------------------------------
# Catalog metadata (cached per table by the caller)
# -----------------------------------------------------------------------------
def has_constraints(meta):
    return bool(meta["keys"] or meta["checks"] or meta["fks"]
                or any(c["notnull"] for c in meta["columns"].values()))


# -----------------------------------------------------------------------------
# Script builders
# -----------------------------------------------------------------------------
def _is_text(type_name):
    return type_name in TEXT_TYPES


def _trigger_off_on(schema, table, meta, mode):
    tgt = f"{q(schema)}.{q(table)}"
    if mode == "replica":
        return "SET LOCAL session_replication_role = replica;\n", ""
    off = "".join(f"ALTER TABLE {tgt} DISABLE TRIGGER {q(t)};\n" for t in meta["triggers"])
    on = "".join(f"ALTER TABLE {tgt} ENABLE TRIGGER {q(t)};\n" for t in meta["triggers"])
    return off, on


def plan_load(meta, header_cols):
    """Decides keys / validations for this file. Returns (plan, problem) - problem is a message or ''."""
    cols = meta["columns"]
    missing = [c for c in header_cols if c not in cols]
    if missing:
        return None, f"Columns in S3 file not found in table: {', '.join(missing[:5])}"
    generated = [c for c in header_cols if cols[c]["generated"]]
    if generated:
        return None, f"File contains generated column(s) that cannot be loaded: {', '.join(generated)}"
    absent_required = [n for n, c in cols.items()
                       if c["notnull"] and not c["hasdef"] and not c["identity"] and n not in header_cols]
    if absent_required:
        return None, ("NOT NULL column(s) without a default are absent from the file: "
                      + ", ".join(absent_required[:5]))
    present = set(header_cols)
    keys = [k for k in meta["keys"] if set(k["cols"]) <= present]
    arbiter = keys[0] if keys else None
    return {
        "present": present,
        "arbiter": arbiter,
        "alt_keys": [k for k in keys if k is not arbiter],
        "not_null": [c for c in header_cols if cols[c]["notnull"]],
        "checks": [c for c in meta["checks"] if set(c["cols"]) <= present],
        "skipped_checks": [c["name"] for c in meta["checks"] if not set(c["cols"]) <= present],
        "fks": [f for f in meta["fks"] if set(f["cols"]) <= present],
        "identity": any(cols[c]["identity"] for c in header_cols),
    }, ""


def build_fast_script(schema, table, header_cols, stream_cmd, meta, trigger_mode, log_sql):
    """Direct COPY for a bare table: one \\copy in one transaction (no staging)."""
    tgt = f"{q(schema)}.{q(table)}"
    off, on = _trigger_off_on(schema, table, meta, trigger_mode)
    col_list = ", ".join(q(c) for c in header_cols)
    return (
        "\\set ON_ERROR_STOP on\nBEGIN;\n" + off +
        f"\\copy {tgt} ({col_list}) FROM PROGRAM '{stream_cmd}' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');\n"
        + on + log_sql + "\nCOMMIT;\n")


# Progress messages of a chunked load: each `RAISE NOTICE '@@SWEEP@@ ...'` reaches the loader's log the moment it is raised
# (sweep_common.run_psql_script_stream), so a slow step shows which one it is and how long every step took.
MARK_SQL = (
    "CREATE FUNCTION pg_temp.sw_mark(label text) RETURNS void LANGUAGE plpgsql AS $f$ DECLARE t0 timestamptz := "
    "nullif(current_setting('sweep.mark', true), '')::timestamptz; BEGIN RAISE NOTICE '@@SWEEP@@ % (+% s)', label, "
    "round(extract(epoch FROM clock_timestamp() - coalesce(t0, clock_timestamp()))::numeric, 1); "
    "PERFORM set_config('sweep.mark', clock_timestamp()::text, true); END $f$;\n"
    "DO $$ BEGIN PERFORM set_config('sweep.mark', clock_timestamp()::text, true); END $$;\n")


def mark_sql(label):
    return f"DO $$ BEGIN PERFORM pg_temp.sw_mark({lit(label)}); END $$;\n"


def plan_notice_sql(label, select_sql):
    """A NOTICE with the plan summary (join method, index / seq scans) that the planner picks for `select_sql` in THIS transaction."""
    return ("DO $$ DECLARE l text; j text := ''; ix int := 0; sq int := 0; bm int := 0; sqn text := ''; BEGIN "
            f"FOR l IN EXECUTE 'EXPLAIN (COSTS OFF) ' || {lit(select_sql)} LOOP "
            "IF j = '' AND l ~ '(Nested Loop|Hash Join|Merge Join)' THEN j := btrim(substring(l from '(Nested Loop|Hash Join|Merge Join)')); END IF; "
            "IF l ~ 'Seq Scan' THEN sq := sq + 1; IF sq <= 3 THEN sqn := sqn || ' ' || coalesce(substring(l from 'on ([^ ]+)'), '?'); END IF; "
            "ELSIF l ~ 'Index (Only )?Scan' THEN ix := ix + 1; "
            "ELSIF l ~ 'Bitmap Heap Scan' THEN bm := bm + 1; END IF; "
            "END LOOP; "
            f"RAISE NOTICE '@@SWEEP@@ plan of %: join=%, index scans=%, bitmap scans=%, seq scans=% %', {lit(label)}, coalesce(nullif(j, ''), '?'), ix, bm, sq, "
            "CASE WHEN sq > 0 THEN ' (' || btrim(sqn) || CASE WHEN sq > 3 THEN ' ...' ELSE '' END || ')' ELSE '' END; "
            "END $$;\n")


def staged_prologue(schema, table, header_cols, meta, trigger_mode, names=None, diag=False):
    """BEGIN, triggers off, the raw staging table (TEMP or UNLOGGED in sweep_stage - see StageNames) and the small temp
    tables (counters, rejects). `diag` adds the step-timing helper (chunked loads: see staged_chunk)."""
    N = names or StageNames("temp")
    off, _ = _trigger_off_on(schema, table, meta, trigger_mode)
    raw_defs = ", ".join(f"{q(c)} text" for c in header_cols)
    head, tail = N.create()
    return ("\\set ON_ERROR_STOP on\n\\pset tuples_only on\n\\pset format unaligned\nBEGIN;\n" + off +
            (MARK_SQL if diag else "") +
            f"{head} {N.raw} (_row_no bigint GENERATED ALWAYS AS IDENTITY, {raw_defs}){tail};\n"
            "CREATE TEMP TABLE _c (k text PRIMARY KEY, n bigint NOT NULL DEFAULT 0) ON COMMIT DROP;\n"
            "CREATE TEMP TABLE _rej (row_no bigint, reason text, detail text, row_data jsonb) ON COMMIT DROP;\n")


def copy_from_program(header_cols, stream_cmd, names=None):
    col_list = ", ".join(q(c) for c in header_cols)
    return f"\\copy {(names or StageNames('temp')).raw} ({col_list}) FROM PROGRAM '{stream_cmd}' WITH (FORMAT csv, HEADER true, ENCODING 'UTF8');\n"


def copy_from_stdin(header_cols, names=None):
    """Chunked loads feed the rows through the script itself (the header line is skipped by the feeder)."""
    col_list = ", ".join(q(c) for c in header_cols)
    return f"\\copy {(names or StageNames('temp')).raw} ({col_list}) FROM STDIN WITH (FORMAT csv, HEADER false, ENCODING 'UTF8');\n"


def staged_validate(schema, table, header_cols, meta, plan, ci=1, names=None, diag=False, label="chunk"):
    """
    First half of staged_chunk, shared with the delta (batched) load: the rows currently in _raw are checked for malformed values,
    copied into the typed staging table (_stg) and checked for NOT NULL / CHECK / foreign keys; every rejected row is removed from
    _stg. Counters `raw|ci` and `lo|ci` are written first. `label` names the step in the progress notices ("chunk 3: ...").
    """
    N = names or StageNames("temp")
    raw, stg = N.raw, N.stg
    cols = meta["columns"]
    sfx = f"|{ci}"
    s = []
    add = s.append

    def mark(text):
        if diag:
            add(mark_sql(f"{label} {ci}: {text}"))
    add(f"INSERT INTO _c SELECT 'raw{sfx}', count(*) FROM {raw};\n"
        f"INSERT INTO _c SELECT 'lo{sfx}', coalesce(min(_row_no), 0) FROM {raw};\n")

    # 1. malformed values (type / length) - one pass over the raw rows
    typed = [c for c in header_cols if not _is_text(cols[c]["type"])]
    if typed:
        tests = ", ".join(
            f"CASE WHEN NOT pg_input_is_valid(NULLIF({q(c)}, ''), {lit(cols[c]['type'])}) THEN {lit(c)} END" for c in typed)
        add("INSERT INTO _rej SELECT _row_no, 'BAD_VALUE', array_to_string(bad, ', '), to_jsonb(x) - '_row_no' - 'bad' "
            f"FROM (SELECT r.*, array_remove(ARRAY[{tests}], NULL) AS bad FROM {raw} r) x WHERE cardinality(bad) > 0;\n")

    # 2. typed staging table: no NOT NULL, no CHECK, no defaults
    sel = []
    for c in header_cols:
        t = cols[c]["type"]
        sel.append(f"{q(c)}::text AS {q(c)}" if _is_text(t) and t == "text"
                   else f"{q(c)}::{t} AS {q(c)}" if _is_text(t)
                   else f"NULLIF({q(c)}, '')::{t} AS {q(c)}")
    head, tail = N.create()
    add(f"{head} {stg}{tail} AS SELECT _row_no, {', '.join(sel)} FROM {raw} r "
        f"WHERE NOT EXISTS (SELECT 1 FROM _rej b WHERE b.row_no = r._row_no);\nTRUNCATE {raw};\n")
    if plan["fks"] or plan["arbiter"] or plan["alt_keys"]:
        # statistics for the staged table, once per chunk, before the first statement that probes the target / a parent
        add(f"ANALYZE {stg};\n")
    mark("read, validated and staged")
    # 3. NOT NULL + CHECK in one pass
    tests = [f"CASE WHEN {q(c)} IS NULL THEN {lit('NOT_NULL:' + c)} END" for c in plan["not_null"]]
    tests += [f"CASE WHEN (({ck['expr']})) IS FALSE THEN {lit('CHECK:' + ck['name'])} END" for ck in plan["checks"]]
    if tests:
        add("INSERT INTO _rej SELECT x._row_no, split_part(r, ':', 1), substr(r, strpos(r, ':') + 1), x.js FROM "
            f"(SELECT s._row_no, to_jsonb(s) - '_row_no' AS js, array_remove(ARRAY[{', '.join(tests)}], NULL) AS reasons "
            f"FROM {stg} s) x CROSS JOIN LATERAL unnest(x.reasons) AS r;\n")

    # 4. foreign keys. A probe is forced through the parent's index only when the parent HAS a unique index on the
    # referenced columns (otherwise a nested loop would scan the parent once per staged row): those run inside one guard.
    fk_sql = []
    for fk in plan["fks"]:
        child = " AND ".join(f"s.{q(c)} IS NOT NULL" for c in fk["cols"])
        match = " AND ".join(f"p.{q(pc)} = s.{q(c)}" for c, pc in zip(fk["cols"], fk["parent_cols"]))
        extra = ""
        if fk["self_ref"]:
            extra = (f" AND NOT EXISTS (SELECT 1 FROM {stg} p WHERE "
                     + " AND ".join(f"p.{q(pc)} = s.{q(c)}" for c, pc in zip(fk["cols"], fk["parent_cols"])) + ")")
        fk_sql.append((bool(fk.get("parent_indexed")),
                       "INSERT INTO _rej SELECT s._row_no, 'FK_MISSING', "
                       f"{lit(fk['name'] + ' -> ' + fk['parent'] + '(' + ','.join(fk['parent_cols']) + ')')}, to_jsonb(s) - '_row_no' "
                       f"FROM {stg} s WHERE {child} AND NOT EXISTS (SELECT 1 FROM {fk['parent']} p WHERE {match}){extra};\n"))
    if any(ix for ix, _ in fk_sql):
        add(probe_guard_begin() + "".join(sql for ix, sql in fk_sql if ix) + probe_guard_end())
    for ix, sql in fk_sql:
        if not ix:
            add(sql)
    if fk_sql:
        mark("foreign key probes")

    # drop everything rejected so far from the staging table
    add(f"DELETE FROM {stg} s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);\n")
    return "".join(s)


def staged_chunk(schema, table, header_cols, meta, plan, max_rejects, ci=1, names=None, diag=False, insert_only=False):
    """
    Everything that happens to the rows currently in _raw (the whole file, or one chunk of it): validation, typed
    staging, key / FK / alternate-key handling, upsert. Counters are written with the chunk number as suffix
    (`raw|3`, `inserted|3`, ...) and summed at the end; the raw / staged tables are emptied / dropped between chunks (memory and
    sort work stay chunk-sized; the DISK space of dropped or truncated tables is only returned at COMMIT).
    `diag` (chunked loads) adds progress NOTICEs: the time of every step and the plan of the alternate-key probe.
    `insert_only` (reload of rejected rows): staged rows whose key already exists in the table are NOT applied; they go to the
    temp table `_skipped` (counter `skipped`) that the caller creates.
    """
    N = names or StageNames("temp")
    stg = N.stg
    tgt = f"{q(schema)}.{q(table)}"
    cols = meta["columns"]
    sfx = f"|{ci}"
    s = []
    add = s.append

    def mark(label):
        if diag:
            add(mark_sql(f"chunk {ci}: {label}"))
    add(staged_validate(schema, table, header_cols, meta, plan, ci, names, diag))

    # 5. duplicates inside the file: primary key first, then every alternate unique key (last row wins)
    for key in ([plan["arbiter"]] if plan["arbiter"] else []) + plan["alt_keys"]:
        kc = ", ".join(q(c) for c in key["cols"])
        notnull = " AND ".join(f"{q(c)} IS NOT NULL" for c in key["cols"])
        add(f"WITH d AS (DELETE FROM {stg} s USING (SELECT _row_no FROM (SELECT _row_no, row_number() OVER "
            f"(PARTITION BY {kc} ORDER BY _row_no DESC) AS rn FROM {stg} WHERE {notnull}) w WHERE rn > 1) l "
            "WHERE s._row_no = l._row_no RETURNING s._row_no, to_jsonb(s) - '_row_no' AS js) "
            f"INSERT INTO _rej SELECT _row_no, 'DUP_IN_FILE', {lit('key ' + key['name'] + ' (' + ','.join(key['cols']) + ')')}, js FROM d;\n")

    mark("duplicates inside the file")

    # 6. alternate keys already used by a DIFFERENT row of the table
    if plan["alt_keys"] and plan["arbiter"]:
        a_cols = plan["arbiter"]["cols"]
        add(probe_guard_begin())            # through the alternate-key index of the target (see sweep_loadpipe.probe_guard_begin)
        for key in plan["alt_keys"]:
            join = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in key["cols"])
            diff = (f"({', '.join('t.' + q(c) for c in a_cols)}) IS DISTINCT FROM "
                    f"({', '.join('s.' + q(c) for c in a_cols)})")
            if diag:
                add(plan_notice_sql(f"alternate key {key['name']} (chunk {ci})", f"SELECT 1 FROM {stg} s JOIN {tgt} t ON {join} WHERE {diff}"))
            add("INSERT INTO _rej SELECT s._row_no, 'ALT_KEY_CONFLICT', "
                f"{lit('key ' + key['name'] + ' (' + ','.join(key['cols']) + ') is used by another row')}, to_jsonb(s) - '_row_no' "
                f"FROM {stg} s JOIN {tgt} t ON {join} WHERE {diff};\n")
            mark(f"alternate key probe {key['name']}")
        add(probe_guard_end())
        add(f"DELETE FROM {stg} s WHERE EXISTS (SELECT 1 FROM _rej r WHERE r.row_no = s._row_no);\n")

    # 6b. insert-only: a row whose key is already in the table is left alone
    if insert_only and plan["arbiter"]:
        kj = " AND ".join(f"t.{q(c)} = s.{q(c)}" for c in plan["arbiter"]["cols"])
        add(probe_guard_begin())
        add(f"INSERT INTO _skipped SELECT s._row_no FROM {stg} s WHERE EXISTS (SELECT 1 FROM {tgt} t WHERE {kj});\n")
        add(probe_guard_end())
        add(f"INSERT INTO _c SELECT 'skipped{sfx}', count(*) FROM _skipped;\n"
            f"DELETE FROM {stg} s USING _skipped k WHERE s._row_no = k._row_no;\n")

    # 7. report what was found (echoed to the client even if the file then fails), then the reject limit
    add(f"INSERT INTO _c SELECT 'rejected{sfx}', count(DISTINCT row_no) FROM _rej WHERE reason <> 'DUP_IN_FILE' "
        f"AND row_no >= (SELECT n FROM _c WHERE k = 'lo{sfx}');\n"
        f"INSERT INTO _c SELECT 'dup{sfx}', count(DISTINCT row_no) FROM _rej WHERE reason = 'DUP_IN_FILE' "
        f"AND row_no >= (SELECT n FROM _c WHERE k = 'lo{sfx}');\n"
        f"INSERT INTO _c SELECT 'staged{sfx}', count(*) FROM {stg};\n")
    add(counts_echo() + rejects_echo())
    add(max_rejects_sql(max_rejects))

    # 8. apply: INSERT ... ON CONFLICT on the arbiter key, updating only rows that differ
    for stmt in upsert_statements(tgt, header_cols, cols, plan["arbiter"], plan["present"], plan["identity"], stg=stg,
                                  sfx=sfx, existing=N.existing, names=N):
        add(stmt)
    add(f"DROP TABLE {stg};\n")
    mark("upsert")
    return "".join(s)


def counts_echo(counters="_c"):
    """The @@COUNTS@@ line: every counter summed by name (the chunk suffix after `|` is dropped)."""
    return ("SELECT '@@COUNTS@@' || json_object_agg(kk, nn) FROM (SELECT split_part(k, '|', 1) AS kk, sum(n) AS nn "
            f"FROM {counters} WHERE split_part(k, '|', 1) <> 'lo' GROUP BY 1) x;\n")


def rejects_echo(rej="_rej"):
    """Reject summary and a sample of the rejected / duplicate rows, echoed to the client."""
    return ("SELECT '@@REJ_BEGIN@@';\n"
            "SELECT '@@REJ_SUMMARY@@' || json_build_object('reason', reason, 'detail', detail, 'n', n) "
            f"FROM (SELECT reason, detail, count(*) AS n FROM {rej} GROUP BY 1, 2 ORDER BY 3 DESC LIMIT 200) g;\n"
            "SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) "
            f"FROM (SELECT * FROM {rej} WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_REJECT_ROWS_PRINTED}) a;\n"
            "SELECT '@@REJ_ROW@@' || json_build_object('row_no', row_no, 'reason', reason, 'detail', detail, 'row', row_data) "
            f"FROM (SELECT * FROM {rej} WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_DUP_ROWS_PRINTED}) a;\n")


def max_rejects_sql(max_rejects, counters="_c", rej="_rej"):
    """Fails the transaction when the rejected rows reach `max_rejects` (0 / None = never)."""
    if not (max_rejects and max_rejects > 0):
        return ""
    return ("DO $$ DECLARE n bigint; msg text; BEGIN "
            f"SELECT coalesce(sum(c.n), 0) INTO n FROM {counters} c WHERE split_part(c.k, '|', 1) = 'rejected'; "
            f"IF n >= {int(max_rejects)} THEN "
            "SELECT string_agg('record ' || row_no || ' ' || reason || ' ' || coalesce(detail, ''), '; ') INTO msg "
            f"FROM (SELECT * FROM {rej} WHERE reason <> 'DUP_IN_FILE' ORDER BY row_no LIMIT 5) f; "
            f"RAISE EXCEPTION 'Too many rejected rows: % (limit {int(max_rejects)}). First: %', n, msg; END IF; END $$;\n")


COUNTS_ECHO = counts_echo()


def staged_epilogue(schema, table, meta, trigger_mode, uri, log_sql, names=None):
    """Row-count check over all chunks, rejects + load_log rows, triggers back on, COMMIT."""
    _, on = _trigger_off_on(schema, table, meta, trigger_mode)
    s = []
    add = s.append
    # 9. nothing may disappear silently
    add("DO $$ DECLARE raw_n bigint; acc bigint; BEGIN "
        "SELECT sum(n) INTO raw_n FROM _c WHERE split_part(k, '|', 1) = 'raw'; "
        "SELECT sum(n) INTO acc FROM _c WHERE split_part(k, '|', 1) IN ('inserted', 'updated', 'unchanged', 'rejected', 'dup'); "
        "IF raw_n IS DISTINCT FROM acc THEN RAISE EXCEPTION 'Row count check failed: % rows read but % accounted for "
        "(inserted + updated + unchanged + rejected + duplicates)', raw_n, acc; END IF; END $$;\n")
    add(COUNTS_ECHO)
    # 10. persist rejects + log, restore triggers, commit
    add(f"DELETE FROM {REJECT_TABLE} WHERE uri = {lit(uri)} AND target_schema = {lit(schema)} AND target_table = {lit(table)};\n"
        f"INSERT INTO {REJECT_TABLE} (uri, target_schema, target_table, row_no, reason, detail, row_data, file_status) "
        f"SELECT {lit(uri)}, {lit(schema)}, {lit(table)}, row_no, reason, detail, row_data, 'LOADED' FROM "
        f"(SELECT * FROM _rej WHERE reason <> 'DUP_IN_FILE' UNION ALL "
        f"(SELECT * FROM _rej WHERE reason = 'DUP_IN_FILE' ORDER BY row_no LIMIT {MAX_REJECT_ROWS_PRINTED})) z;\n")
    add((names or StageNames("temp")).drop_sql())          # cluster staging: drop the tables before the COMMIT
    add(on)
    add(log_sql + "\nCOMMIT;\n")
    return "".join(s)


def build_staged_script(schema, table, header_cols, stream_cmd, meta, plan, trigger_mode, max_rejects, uri, log_sql,
                        names=None):
    """Whole file in one pass (\\copy FROM PROGRAM) - one chunk."""
    return (staged_prologue(schema, table, header_cols, meta, trigger_mode, names)
            + copy_from_program(header_cols, stream_cmd, names)
            + staged_chunk(schema, table, header_cols, meta, plan, max_rejects, 1, names)
            + staged_epilogue(schema, table, meta, trigger_mode, uri, log_sql, names))


def fast_bulk_blockers(meta, header_cols):
    """
    Reasons why a table cannot take the direct-COPY path (empty list = it can). Only a BARE table qualifies - no
    primary / unique key, foreign key, CHECK, index of any kind (also on the partitions of a partitioned table) and
    no user trigger (enabled or disabled) - and the file must not carry a GENERATED ALWAYS identity column. The table
    may already hold rows (part files of one table). NOT NULL columns, identity BY DEFAULT and serial defaults do NOT
    block: COPY enforces NOT NULL itself (a NULL fails the file, which rolls back). Every reason names the object.
    """
    def names(items, fmt, limit=3):
        shown = [fmt(i) for i in items[:limit]]
        return ", ".join(shown) + (f" (+{len(items) - limit} more)" if len(items) > limit else "")

    def idx_label(i):
        where = f" on {i['table']}" if i["table"] != meta.get("table") else ""          # an index of a partition
        if i["primary"]:
            return f"primary key {i['name']}{where}"
        if i["unique"] and i["constraint"]:
            return f"unique constraint {i['name']}{where}"
        kind = ("unique index" if i["unique"] else "index") + f" {i['name']}{where}"
        extra = [w for w, on in (("partial", i["partial"]), ("expression", i["expr"]), ("invalid", not i["valid"])) if on]
        return kind + (f" ({', '.join(extra)})" if extra else "")

    why = []
    if meta["indexes"]:
        why.append("table has " + names(meta["indexes"], idx_label))
    if meta["keys"] and not meta["indexes"]:       # (keys come from pg_index, so this is only a safety net)
        why.append("table has primary / unique key " + names(meta["keys"], lambda k: k["name"]))
    if meta["checks"]:
        why.append("table has CHECK constraint " + names(meta["checks"], lambda c: c["name"]))
    if meta["fks"]:
        why.append("table has foreign key " + names(meta["fks"], lambda f: f["name"]))
    if meta["all_triggers"]:
        why.append("table has trigger " + names(meta["all_triggers"], lambda t: t["name"] + ("" if t["enabled"] else " (disabled)")))
    always = [c for c in header_cols if meta["columns"][c]["identity"] == "a"]
    if always:
        why.append("file carries GENERATED ALWAYS identity column " + ", ".join(always))
    return why


def probe_notes(meta, plan):
    """
    (guarded, warnings) for the diagnostic lines of one file: which probes run through an index
    (`index-probe guard: FK fk_x (parent indexed), alt key ak_y, primary key`) and what could not be pre-checked.
    """
    guarded, warnings = [], []
    for fk in plan["fks"]:
        if fk.get("parent_indexed"):
            guarded.append(f"FK {fk['name']} (parent indexed)")
        else:
            warnings.append(f"FK {fk['name']} -> {fk['parent']}: no unique index on the referenced columns, probe not forced")
    if plan["arbiter"] and plan["alt_keys"]:
        guarded += [f"alt key {k['name']}" for k in plan["alt_keys"]]
    if plan["arbiter"]:
        guarded.append("primary key" if plan["arbiter"].get("primary") else f"key {plan['arbiter']['name']}")
    table = meta.get("table")
    parent_unique = [i for i in meta.get("indexes", []) if i["unique"] and i["valid"] and i["table"] == table]
    child_unique = [i for i in meta.get("indexes", []) if i["unique"] and i["valid"] and i["table"] != table]
    if child_unique and not parent_unique:
        warnings.append(f"{table}: alternate-key conflicts cannot be pre-checked: no valid unique index on the parent; "
                        f"{len({i['table'] for i in child_unique})} partition(s) have one ({', '.join(sorted({i['name'] for i in child_unique})[:5])})")
    return guarded, warnings


def load_log_insert(uri, schema, table, size_bytes, file_format, worker_id, s3_meta=None):
    """load_log row of the file (one row per URI, refreshed on a reload) incl. the S3 metadata it was loaded with."""
    lm, etag, size = meta_sql_values(s3_meta)
    return (f"INSERT INTO {LOAD_LOG_TABLE} (uri, target_schema, target_table, size_bytes, file_format, worker_id, status, "
            f"s3_last_modified, s3_etag, s3_size) "
            f"VALUES ({lit(uri)}, {lit(schema)}, {lit(table)}, {size_bytes}, {lit(file_format)}, {worker_id}, 'SUCCESS', "
            f"{lm}, {etag}, {size}) "
            f"ON CONFLICT (uri) DO UPDATE SET loaded_at = now(), status = 'SUCCESS', size_bytes = EXCLUDED.size_bytes, "
            f"s3_last_modified = EXCLUDED.s3_last_modified, s3_etag = EXCLUDED.s3_etag, s3_size = EXCLUDED.s3_size;")

