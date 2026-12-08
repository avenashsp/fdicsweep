"""5.8.8 delta (batched) load of big keyed files: same result as the single-pass load, committed batches, rerun after a failure."""
import logging
import re
import subprocess
import sys
from pathlib import Path

import pytest

import sweep_common as c
from oracle import oracle_06_delta as d
from oracle import oracle_06_load_data as o6
from oracle import oracle_06_pipeline as pl

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def _fresh(pg_db):
    o6.META_CACHE.clear()
    o6.PK_CACHE.clear()
    pl.ensure_reject_table()
    c.run_psql(f"TRUNCATE {pl.REJECT_TABLE}")
    c.run_psql("CREATE SCHEMA IF NOT EXISTS sweep_stage")
    yield


def _t(schema, table, ddl):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"; DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE; '
               f'CREATE TABLE "{schema}"."{table}" ({ddl});')


def _q(sql):
    return c.run_psql(sql, tuples_only=True)


def _job(path, schema, table):
    return {"uri": str(path), "target_schema": schema, "target_table": table, "size_bytes": path.stat().st_size,
            "size_mb": 0.01, "filename": path.name, "file_format": "gzip"}


def _load(gz_file, name, text, schema, table, **kw):
    o6.META_CACHE.clear()
    return o6.load_single_file(_job(gz_file(name, text), schema, table), worker_id=1, **kw)


def _single(gz_file, name, text, schema, table, **kw):
    return _load(gz_file, name, text, schema, table, **kw)                        # a small file: one transaction


def _delta(gz_file, name, text, schema, table, rows=3, batch=4, **kw):
    return _load(gz_file, name, text, schema, table, chunk_rows=rows, chunk_min_mb=0, delta_rows=batch, **kw)


def _no_stage_tables():
    return _q("SELECT count(*) FROM pg_class WHERE relnamespace = to_regnamespace('sweep_stage') AND relkind IN ('r','p')")


def _state(schema, table, order="id"):
    return _q(f'SELECT coalesce(string_agg(t::text, \';\' ORDER BY {order}), \'\') FROM "{schema}"."{table}" t')


def _counts(o):
    return (o.inserted, o.updated, o.unchanged, o.rejected, o.duplicates, o.read)


def _same(gz_file, ddl, body, order="id", **kw):
    """Loads `body` once in one transaction and once as a delta (3-row chunks, 4-row batches); both must agree."""
    _t("ds", "single", ddl)
    _t("ds", "delta", ddl)
    a = _single(gz_file, "a.csv.gz", body, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", body, "ds", "delta", **kw)
    assert a.status == "SUCCESS", a.error
    assert b.status == "SUCCESS", b.error
    assert (a.path, b.path) == ("staged", "staged, delta batches")
    assert b.staging == "cluster"
    assert _counts(b) == _counts(a), (_counts(a), _counts(b))
    assert b.read == b.inserted + b.updated + b.unchanged + b.rejected + b.duplicates
    assert _state("ds", "delta", order) == _state("ds", "single", order)
    assert _no_stage_tables() == "0"
    return a, b


# ----------------------------------------------------------------------------- same result as one transaction
def test_repeated_keys_inside_and_across_batches_give_the_single_pass_result(gz_file):
    body = ("id,v,n\n" + "".join(f"{i},v{i},{i}\n" for i in range(1, 13))
            + "3,v3b,30\n1,v1b,10\n12,v12b,120\n3,v3c,33\n7,v7b,70\n")            # older versions of keys in every batch
    a, b = _same(gz_file, "id int primary key, v text, n int", body)
    assert b.duplicates == 5 and b.inserted == 12
    assert _q("SELECT v FROM ds.delta WHERE id = 3") == "v3c"                      # the LAST line wins


def test_second_delivery_counts_updated_and_unchanged(gz_file):
    ddl = "id int primary key, v text"
    _t("d2", "t", ddl)
    first = "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 11))
    assert _delta(gz_file, "a.csv.gz", first, "d2", "t").inserted == 10
    second = "id,v\n" + "".join(f"{i},{'new' if i % 3 == 0 else 'v' + str(i)}\n" for i in range(1, 11)) + "3,newer\n"
    o = _delta(gz_file, "b.csv.gz", second, "d2", "t")
    assert (o.inserted, o.updated, o.unchanged, o.duplicates, o.read) == (0, 3, 7, 1, 11)
    assert _q("SELECT v FROM d2.t WHERE id = 3") == "newer"


def test_the_load_runs_in_several_committed_batches(gz_file, caplog):
    _t("d3", "t", "id int primary key, v text")
    body = "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 13))
    with caplog.at_level(logging.INFO):
        o = _delta(gz_file, "a.csv.gz", body, "d3", "t", batch=4)
    assert o.status == "SUCCESS" and o.inserted == 12
    committed = [r.getMessage() for r in caplog.records if "committed (" in r.getMessage()]
    assert len(committed) == 3 and "batch 1/3 committed" in committed[0] and "batch 3/3 committed" in committed[2]
    assert o.path == "staged, delta batches"


def test_composite_text_key_across_batches(gz_file):
    body = ("a,b,v\n" + "".join(f"k{i % 4},{i},v{i}\n" for i in range(1, 11)) + "k1,1,again\nk3,3,again\n")
    a, b = _same(gz_file, "a text, b int, v text, primary key (a, b)", body, order="a, b")
    assert b.duplicates == 2


# ----------------------------------------------------------------------------- alternate keys
def test_alternate_key_duplicates_inside_a_batch_follow_last_row_wins(gz_file):
    # keys 1-4, 5-8 and 9-12 are the three batches: ids 6 and 7 want code Z in the same batch (7 is later and wins); id 5 moves from
    # code B to C and id 4 then takes B (inside different batches, no clash because the last version of 5 is C)
    body = ("id,code,v\n1,A,x\n2,D,x\n3,E,x\n4,F,x\n5,B,x\n6,Z,x\n7,Z,x\n8,I,x\n9,J,x\n10,K,x\n11,L,x\n12,M,x\n"
            "5,C,y\n8,N,y\n")
    a, b = _same(gz_file, "id int primary key, code text unique, v text", body)
    assert b.duplicates >= 3
    assert _q("SELECT string_agg(id::text, ',' ORDER BY id) FROM ds.delta WHERE code = 'Z'") == "7"


def test_alternate_key_clash_between_two_batches_rejects_the_later_row(gz_file):
    # id 1 (first batch) and id 12 (last batch) share code A. The batch of id 1 is already committed when id 12 comes, so id 12 is
    # rejected ALT_KEY_CONFLICT (a single transaction would let the later row win - SWEEP_DELTA_BATCH_ROWS=0 does that)
    _t("ds", "delta", "id int primary key, code text unique, v text")
    body = "id,code,v\n1,A,x\n2,D,x\n3,E,x\n4,F,x\n5,B,x\n6,G,x\n7,H,x\n8,I,x\n9,J,x\n10,K,x\n11,L,x\n12,A,x\n"
    b = _delta(gz_file, "b.csv.gz", body, "ds", "delta")
    assert b.status == "SUCCESS", b.error
    assert (b.inserted, b.rejected, b.duplicates, b.read) == (11, 1, 0, 12)
    assert _q("SELECT string_agg(id::text, ',' ORDER BY id) FROM ds.delta WHERE code = 'A'") == "1"
    assert _q(f"SELECT string_agg(row_no || ':' || reason, ',') FROM {pl.REJECT_TABLE} WHERE target_table = 'delta'") == "12:ALT_KEY_CONFLICT"


def test_alternate_key_used_by_a_row_that_is_already_in_the_table_is_rejected_in_every_batch(gz_file):
    ddl = "id int primary key, code text unique, v text"
    for name in ("single", "delta"):
        _t("ds", name, ddl)
        c.run_psql(f"INSERT INTO ds.{name} VALUES (100, 'X', 'old'), (101, 'Y', 'old')")
    body = "id,code,v\n1,a,x\n2,X,x\n3,c,x\n4,d,x\n5,e,x\n6,Y,x\n7,g,x\n8,h,x\n"
    a = _single(gz_file, "a.csv.gz", body, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", body, "ds", "delta")
    assert (a.status, b.status) == ("SUCCESS", "SUCCESS")
    assert _counts(b) == _counts(a) and b.rejected == 2
    assert _state("ds", "delta") == _state("ds", "single")
    assert _q(f"SELECT string_agg(row_no || ':' || reason, ',' ORDER BY row_no) FROM {pl.REJECT_TABLE} WHERE target_table = 'delta'") \
        == _q(f"SELECT string_agg(row_no || ':' || reason, ',' ORDER BY row_no) FROM {pl.REJECT_TABLE} WHERE target_table = 'single'") == "2:ALT_KEY_CONFLICT,6:ALT_KEY_CONFLICT"


def test_two_alternate_keys(gz_file):
    body = ("id,c1,c2\n1,a1,p1\n2,b,q\n3,c,r\n4,d,s\n5,a,p\n6,f,u\n7,g,p\n8,a,w\n9,i,x\n10,j,y\n11,k,z\n12,l,zz\n")
    a, b = _same(gz_file, "id int primary key, c1 text unique, c2 text unique", body)
    assert b.duplicates == 1                       # id 5 loses c1 'a' to id 8; as a loser it no longer competes with id 7 for c2 'p'


def test_null_in_a_unique_key_column_loads_every_such_row(gz_file):
    body = "a,v\n1,x\n,n1\n2,x\n,n2\n3,x\n4,x\n,n3\n5,x\n1,again\n"
    a, b = _same(gz_file, "a int unique, v text", body, order="a nulls last, v", rows=2, batch=3)
    assert b.inserted == 8 and b.duplicates == 1


# ----------------------------------------------------------------------------- rejects
def test_rejects_reconcile_like_a_single_pass(gz_file):
    ddl = "id int primary key, v text not null, n int check (n >= 0), pid int references ds.parent(id)"
    _t("ds", "parent", "id int primary key")
    c.run_psql("INSERT INTO ds.parent VALUES (1), (2)")
    for name in ("single", "delta"):
        _t("ds", name, ddl)
    body = ("id,v,n,pid\n1,a,1,1\n2,,2,1\n3,c,x,1\n4,d,-4,1\n5,e,5,9\n6,f,6,2\n7,g,7,\n8,h,8,1\n9,i,9,2\n10,j,10,1\n6,f2,66,2\n11,k,11,1\n")
    a = _single(gz_file, "a.csv.gz", body, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", body, "ds", "delta")
    assert (a.status, b.status) == ("SUCCESS", "SUCCESS")
    assert _counts(b) == _counts(a) and b.rejected == 4
    assert _state("ds", "delta") == _state("ds", "single")
    sel = (f"SELECT string_agg(row_no || ':' || reason, ',' ORDER BY row_no) FROM {pl.REJECT_TABLE} "
           "WHERE target_table = '{}' AND reason <> 'DUP_IN_FILE'")
    assert _q(sel.format("delta")) == _q(sel.format("single"))
    assert {(r["reason"], r["n"]) for r in b.reject_summary} >= {("BAD_VALUE", 1), ("NOT_NULL", 1), ("CHECK", 1), ("FK_MISSING", 1)}
    assert ("DUP_IN_FILE", 1) in {(r["reason"], r["n"]) for r in b.reject_summary}


def test_reject_limit_stops_the_file_before_the_table_is_touched(gz_file):
    _t("d4", "t", "id int primary key, v text not null")
    body = "id,v\n" + "".join(f"{i},\n" for i in range(1, 7)) + "100,ok\n"
    o = _delta(gz_file, "a.csv.gz", body, "d4", "t", rows=2, max_rejects=5)
    assert o.status == "FAILED" and "Too many rejected rows" in o.error
    assert _q("SELECT count(*) FROM d4.t") == "0"
    assert _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE}") == "0"
    assert _no_stage_tables() == "0"
    assert _q(f"SELECT count(*) FROM {pl.REJECT_TABLE} WHERE file_status = 'FILE_FAILED'") != "0"        # the sample is kept for review


# ----------------------------------------------------------------------------- failure and rerun
def _break_batch(monkeypatch, which, message="division by zero", times=1):   # the batch script fails with a data error
    real = d.batch_sql
    calls = []

    def patched(*a, **k):
        i = a[8] if len(a) > 8 else k["i"]
        calls.append(i + 1)
        script = real(*a, **k)
        if i + 1 == which and calls.count(which) <= times:
            script = script.replace("BEGIN;\n", f"BEGIN;\nDO $$ BEGIN RAISE EXCEPTION '{message}'; END $$;\n", 1)
        return script
    monkeypatch.setattr(d, "batch_sql", patched)
    return calls


def test_a_failure_in_a_later_batch_keeps_the_earlier_ones_and_a_rerun_completes_the_file(gz_file, monkeypatch):
    _t("d5", "t", "id int primary key, v text")
    body = "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 13)) + "2,v2b\n"
    real = d.batch_sql
    _break_batch(monkeypatch, 2)
    o = _delta(gz_file, "a.csv.gz", body, "d5", "t")
    assert o.status == "FAILED" and re.search(r"Delta load stopped in batch 2 of \d", o.error) and "already committed" in o.error
    committed = int(_q("SELECT count(*) FROM d5.t"))
    assert 0 < committed < 12                                                      # the first batch only
    assert _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE}") == "0"                    # the file is not marked as loaded
    assert _no_stage_tables() == "0"
    monkeypatch.setattr(d, "batch_sql", real)
    o = _delta(gz_file, "a.csv.gz", body, "d5", "t")
    assert o.status == "SUCCESS" and o.read == o.inserted + o.updated + o.unchanged + o.rejected + o.duplicates
    assert (o.inserted, o.unchanged, o.duplicates) == (12 - committed, committed, 1)
    assert _q("SELECT count(*), max(v) FILTER (WHERE id = 2) FROM d5.t").replace(" ", "") == "12|v2b"
    assert _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE}") == "1"
    assert _no_stage_tables() == "0"


def test_a_transient_error_re_runs_only_the_failed_batch(gz_file, monkeypatch):
    import subprocess
    _t("d6", "t", "id int primary key, v text")
    body = "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 13))
    real = d.run_psql_script_stream
    ran, failed = [], []

    def flaky(segments, **kw):
        segments = list(segments)
        script = "".join(x for x in segments if isinstance(x, str))
        label = next((f"batch {n}" for n in range(1, 9) if f"batch {n}/" in script and "CREATE TEMP TABLE _c" in script), None)
        if label:
            ran.append(label)
            if label == "batch 2" and not failed:
                failed.append(1)
                return subprocess.CompletedProcess([], 1, "", "psql: error: server closed the connection unexpectedly")
        return real(iter(segments), **kw)
    monkeypatch.setattr(d, "run_psql_script_stream", flaky)
    o = _delta(gz_file, "a.csv.gz", body, "d6", "t")
    assert o.status == "SUCCESS", o.error
    assert (o.inserted, o.read) == (12, 12)
    assert ran.count("batch 2") == 2 and ran.count("batch 1") == 1 and ran.count("batch 3") == 1   # only the failed batch ran again
    assert _q("SELECT count(*) FROM d6.t") == "12" and _no_stage_tables() == "0"


def test_a_truncated_stream_commits_nothing_and_leaves_no_staging(pg_db, tmp_path):
    import gzip
    _t("d7", "t", "a int primary key, b int")
    good = gzip.compress(("a,b\n" + "".join(f"{i},{i}\n" for i in range(20000))).encode())
    bad = tmp_path / "bad.csv.gz"
    bad.write_bytes(good[: len(good) // 2])
    o6.META_CACHE.clear()
    o = o6.load_single_file(_job(bad, "d7", "t"), worker_id=1, chunk_rows=1000, chunk_min_mb=0, delta_rows=5000)
    assert o.status == "FAILED"
    assert _q("SELECT count(*) FROM d7.t") == "0" and _no_stage_tables() == "0"


# ----------------------------------------------------------------------------- when it is (not) used
def test_a_keyless_table_keeps_the_plain_chunked_path(gz_file):
    _t("d8", "t", "a int, b int")
    o = _delta(gz_file, "a.csv.gz", "a,b\n1,1\n2,2\n3,3\n4,4\n", "d8", "t")
    assert o.status == "SUCCESS" and o.path == "staged, chunked" and o.inserted == 4


def test_delta_rows_zero_turns_the_batches_off(gz_file):
    _t("d9", "t", "id int primary key, v text")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n3,c\n1,z\n", "d9", "t", chunk_rows=2, chunk_min_mb=0, delta_rows=0)
    assert o.status == "SUCCESS" and o.path == "staged, chunked"


def test_small_files_are_not_batched(gz_file):
    _t("da", "t", "id int primary key, v text")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n", "da", "t", delta_rows=4)           # below chunk_min_mb: single pass
    assert o.status == "SUCCESS" and o.path == "staged"


def test_a_leftover_staging_table_of_a_crashed_run_is_replaced(gz_file):
    _t("db", "t", "id int primary key, v text")
    body = "id,v\n1,a\n2,b\n3,c\n"
    names = d.delta_names(str(gz_file("a.csv.gz", body)), "db", "t")
    c.run_psql(f"CREATE UNLOGGED TABLE {names.all} (x int); CREATE UNLOGGED TABLE {names.raw} (x int);")
    o = _delta(gz_file, "a.csv.gz", body, "db", "t")
    assert o.status == "SUCCESS" and o.inserted == 3 and _no_stage_tables() == "0"


def test_a_partitioned_target(gz_file):
    ddl = ("id int, day int, v text, primary key (id, day), unique (v, day)) PARTITION BY RANGE (day); "
           "CREATE TABLE ds.part_{n}_1 PARTITION OF ds.{n} FOR VALUES FROM (0) TO (10); "
           "CREATE TABLE ds.part_{n}_2 PARTITION OF ds.{n} FOR VALUES FROM (10) TO (100")
    for n in ("single", "delta"):
        c.run_psql(f"CREATE SCHEMA IF NOT EXISTS ds; DROP TABLE IF EXISTS ds.{n} CASCADE; CREATE TABLE ds.{n} ({ddl.format(n=n)});")
    body = "id,day,v\n" + "".join(f"{i},{i % 20},v{i}\n" for i in range(1, 25)) + "5,5,v5b\n21,1,v21b\n"
    o6.META_CACHE.clear()
    a = _single(gz_file, "a.csv.gz", body, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", body, "ds", "delta")
    assert (a.status, b.status) == ("SUCCESS", "SUCCESS"), (a.error, b.error)
    assert _counts(a) == _counts(b)
    assert _state("ds", "delta", "id, day") == _state("ds", "single", "id, day")


# ----------------------------------------------------------------------------- units
def test_settings_parse(monkeypatch):
    assert d.delta_batch_rows({}) == 5_000_000
    assert d.delta_batch_rows({"SWEEP_DELTA_BATCH_ROWS": "2_000_000"}) == 2_000_000
    assert d.delta_batch_rows({"SWEEP_DELTA_BATCH_ROWS": "0"}) == 0
    with pytest.raises(ValueError):
        d.delta_batch_rows({"SWEEP_DELTA_BATCH_ROWS": "five million"})
    assert d.delta_work_mem({}) == "1GB" and d.delta_work_mem({"SWEEP_DELTA_WORK_MEM": "512 MB"}) == "512MB"
    with pytest.raises(ValueError):
        d.delta_work_mem({"SWEEP_DELTA_WORK_MEM": "1GB; DROP TABLE x"})


def test_batch_predicates_cover_every_key_exactly_once():
    meta = {"columns": {"a": {"type": "text"}, "b": {"type": "integer"}}}
    plan = {"arbiter": {"name": "pk", "cols": ["a", "b"]}}
    bounds = [["k", "5"], ["m", "1"]]
    p = [d.batch_predicate(plan, meta, bounds, i) for i in range(3)]
    assert "NOT (" in p[0] and "< ('k'::text, '5'::integer)" in p[0]
    assert ">= ('k'::text, '5'::integer)" in p[1] and "< ('m'::text, '1'::integer)" in p[1] and "IS NOT NULL" in p[1]
    assert ">= ('m'::text, '1'::integer)" in p[2] and "<" not in p[2].replace("<>", "")
    assert d.batch_predicate(plan, meta, [], 0) == "TRUE"


def test_staging_names_are_stable_per_file_and_differ_between_files():
    a, b = d.delta_names("s3://b/x.gz", "s", "t"), d.delta_names("s3://b/x.gz", "s", "t")
    assert a.all == b.all and a.all != d.delta_names("s3://b/y.gz", "s", "t").all
    assert "sweep_stage" in a.all and a.all in d.cleanup_sql(a)


def test_progress_line_estimates_the_time_left():
    t = d.eta_text(3, 60, 3 * 660, 15_000_000, 296_150_726)
    assert "progress 3/60 batches" in t and "5%" in t and "average 11m 00s per batch" in t and "about 10h 27m left" in t


# ----------------------------------------------------------------------------- --plain-insert / --skip-batches (5.92)
BODY12 = "id,code,v\n" + "".join(f"{i},c{i},x{i}\n" for i in range(1, 13))
DDL_AK = "id int primary key, code text unique, v text"


def _modes(o):
    return dict(p.rsplit(" ", 1) for p in o.batch_modes.split(", ")) if o.batch_modes else {}


def test_plain_insert_loads_new_rows_like_the_upsert_path_and_sorts_by_key(gz_file, caplog):
    import logging
    caplog.set_level(logging.INFO)
    _t("ds", "single", DDL_AK)
    _t("ds", "delta", DDL_AK)
    a = _single(gz_file, "a.csv.gz", BODY12, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", plain_insert=True)
    assert (a.status, b.status) == ("SUCCESS", "SUCCESS"), b.error
    assert _counts(b) == _counts(a) and _state("ds", "delta") == _state("ds", "single")
    assert _modes(b) == {"plain insert": "3"}
    text = caplog.text
    assert "plain insert mode" in text and "rows selected and sorted by id" in text and "committed (plain insert)" in text
    assert _no_stage_tables() == "0"


def test_a_primary_key_clash_only_sets_that_row_aside_and_the_rest_of_the_batch_is_inserted(gz_file, caplog):
    import logging
    caplog.set_level(logging.INFO)
    for n in ("single", "delta"):
        _t("ds", n, DDL_AK)
        c.run_psql(f"INSERT INTO ds.{n} VALUES (1, 'c1', 'old'), (2, 'zz', 'old')")        # clash inside the FIRST batch (ids 1-4)
    a = _single(gz_file, "a.csv.gz", BODY12, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", plain_insert=True)
    assert (a.status, b.status) == ("SUCCESS", "SUCCESS"), b.error
    assert _counts(b) == _counts(a) and b.updated == 2
    assert _state("ds", "delta") == _state("ds", "single")
    assert _modes(b) == {"plain insert": "3"}
    assert "committed (plain insert, 2 rows left for probe + upsert)" in caplog.text and "rolled back" not in caplog.text


def test_an_alternate_key_clash_with_a_row_in_the_table_is_rejected_like_before(gz_file):
    for n in ("single", "delta"):
        _t("ds", n, DDL_AK)
        c.run_psql(f"INSERT INTO ds.{n} VALUES (100, 'c6', 'old')")                          # code c6 is wanted by id 6 (second batch)
    a = _single(gz_file, "a.csv.gz", BODY12, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", plain_insert=True)
    assert (a.status, b.status) == ("SUCCESS", "SUCCESS"), b.error
    assert _counts(b) == _counts(a) and b.rejected == 1
    assert _state("ds", "delta") == _state("ds", "single")
    assert _modes(b) == {"plain insert": "3"}


def test_plain_insert_into_a_partitioned_table_is_sorted_by_the_partition_key(gz_file):
    ddl = ("id int, day int, v text, primary key (id, day), unique (v, day)) PARTITION BY RANGE (day); "
           "CREATE TABLE ds.part_pi_1 PARTITION OF ds.pi FOR VALUES FROM (0) TO (10); "
           "CREATE TABLE ds.part_pi_2 PARTITION OF ds.pi FOR VALUES FROM (10) TO (100")
    c.run_psql(f"CREATE SCHEMA IF NOT EXISTS ds; DROP TABLE IF EXISTS ds.pi CASCADE; CREATE TABLE ds.pi ({ddl});")
    assert d.partition_columns("ds", "pi") == ["day"]
    assert d.insert_order({"arbiter": {"cols": ["id", "day"]}}, ["id", "day", "v"], ["day"]) == ["day", "id"]
    body = "id,day,v\n" + "".join(f"{i},{i * 7 % 90},v{i}\n" for i in range(1, 13))
    b = _delta(gz_file, "b.csv.gz", body, "ds", "pi", plain_insert=True)
    assert b.status == "SUCCESS" and b.inserted == 12, b.error
    assert _q("SELECT count(*) FROM ds.part_pi_1") != "0" and _q("SELECT count(*) FROM ds.part_pi_2") != "0"
    assert _modes(b) == {"plain insert": "3"}


def test_skip_batches_leaves_the_committed_batches_alone_and_the_counts_reconcile(gz_file):
    for n in ("single", "delta"):
        _t("ds", n, DDL_AK)
    a = _single(gz_file, "a.csv.gz", BODY12, "ds", "single")
    c.run_psql("INSERT INTO ds.delta SELECT * FROM ds.single WHERE id <= 4")                  # what batch 1 committed in the earlier run
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", plain_insert=True, skip_batches=1)
    assert b.status == "SUCCESS", b.error
    assert (b.inserted, b.skipped, b.read) == (8, 4, 12)
    assert b.read == b.inserted + b.updated + b.unchanged + b.rejected + b.duplicates + b.skipped
    assert _state("ds", "delta") == _state("ds", "single")
    assert _modes(b) == {"plain insert": "2", "skipped": "1"}


def test_skip_batches_also_works_with_the_upsert_path(gz_file):
    _t("ds", "delta", DDL_AK)
    c.run_psql("INSERT INTO ds.delta VALUES (1, 'c1', 'x1'), (2, 'c2', 'x2'), (3, 'c3', 'x3'), (4, 'c4', 'x4')")
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", skip_batches=1)
    assert b.status == "SUCCESS" and (b.inserted, b.skipped) == (8, 4), b.error
    assert _q("SELECT count(*) FROM ds.delta") == "12" and _modes(b) == {"probe + upsert": "2", "skipped": "1"}


def test_skip_batches_beyond_the_last_batch_fails_and_leaves_nothing(gz_file):
    _t("ds", "delta", DDL_AK)
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", skip_batches=3)
    assert b.status == "FAILED" and "only 3 batch" in b.error
    assert _q("SELECT count(*) FROM ds.delta") == "0" and _no_stage_tables() == "0"


def test_the_flags_are_exposed_on_oracle_load_data():
    out = subprocess.run([sys.executable, "sweep.py", "oracle", "load-data", "--help"], cwd=ROOT, capture_output=True, text=True).stdout
    assert "--plain-insert" in out and "--skip-batches" in out and "--stop-after-batches" in out


def test_stop_after_batches_loads_only_the_first_batches_and_the_rest_follows_with_skip_batches(gz_file):
    for n in ("single", "delta"):
        _t("ds", n, DDL_AK)
    a = _single(gz_file, "a.csv.gz", BODY12, "ds", "single")
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", plain_insert=True, stop_after_batches=1)        # batches 1 of 3
    assert b.status == "SUCCESS", b.error
    assert (b.inserted, b.skipped, b.read) == (4, 8, 12) and _q("SELECT max(id) FROM ds.delta") == "4"
    assert b.read == b.inserted + b.updated + b.unchanged + b.rejected + b.duplicates + b.skipped
    assert _modes(b) == {"plain insert": "1", "skipped": "2"}
    m = _delta(gz_file, "m.csv.gz", BODY12, "ds", "delta", plain_insert=True, skip_batches=1, stop_after_batches=2)   # the middle batch only
    assert (m.status, m.inserted, m.skipped) == ("SUCCESS", 4, 8) and _q("SELECT max(id) FROM ds.delta") == "8"
    r = _delta(gz_file, "r.csv.gz", BODY12, "ds", "delta", plain_insert=True, skip_batches=2)            # the rest
    assert (r.status, r.inserted, r.skipped) == ("SUCCESS", 4, 8)
    assert _state("ds", "delta") == _state("ds", "single")


def test_stop_after_batches_not_above_skip_batches_fails_and_leaves_nothing(gz_file):
    _t("ds", "delta", DDL_AK)
    b = _delta(gz_file, "b.csv.gz", BODY12, "ds", "delta", skip_batches=2, stop_after_batches=2)
    assert b.status == "FAILED" and "nothing would be left to load" in b.error
    assert _q("SELECT count(*) FROM ds.delta") == "0" and _no_stage_tables() == "0"
