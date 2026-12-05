"""Oracle Step 06 staged upsert pipeline: bad rows, alternate keys, triggers, reject limit (needs PostgreSQL)."""

import pytest

import sweep_common as c
from oracle import oracle_06_load_data as o6
from oracle import oracle_06_pipeline as pl

pytestmark = pytest.mark.integration


@pytest.fixture(autouse=True)
def _fresh(pg_db):
    o6.META_CACHE.clear()
    o6.PK_CACHE.clear()
    pl.ensure_reject_table()
    c.run_psql(f"TRUNCATE {pl.REJECT_TABLE}")
    yield


def _t(schema, table, ddl):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"; DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE; '
               f'CREATE TABLE "{schema}"."{table}" ({ddl});')


def _job(path, schema, table):
    return {"uri": str(path), "target_schema": schema, "target_table": table, "size_bytes": path.stat().st_size,
            "size_mb": 0.01, "filename": path.name, "file_format": "gzip"}


def _load(gz_file, name, text, schema, table, **kw):
    o6.META_CACHE.clear()
    return o6.load_single_file(_job(gz_file(name, text), schema, table), worker_id=1, **kw)


def _q(sql):
    return c.run_psql(sql, tuples_only=True)


def test_upsert_counts_and_reconciliation(gz_file):
    _t("p1", "t", "id int primary key, v text")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n", "p1", "t")
    assert (o.status, o.inserted, o.updated, o.rejected) == ("SUCCESS", 2, 0, 0)
    o = _load(gz_file, "b.csv.gz", "id,v\n1,a\n2,changed\n3,c\n2,last\n", "p1", "t")
    assert o.status == "SUCCESS"
    assert o.read == o.inserted + o.updated + o.unchanged + o.rejected + o.duplicates
    assert (o.inserted, o.duplicates) == (1, 1)
    assert _q("SELECT v FROM p1.t WHERE id=2") == "last"


def test_not_null_violation_is_rejected_not_fatal(gz_file):
    _t("p2", "t", "id int primary key, v text not null")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,\n3,c\n", "p2", "t")
    assert (o.status, o.inserted, o.rejected) == ("SUCCESS", 2, 1)
    assert _q(f"SELECT reason FROM {pl.REJECT_TABLE}") == "NOT_NULL"


def test_check_constraint_violation_is_rejected(gz_file):
    _t("p3", "t", "id int primary key, qty int check (qty >= 0)")
    o = _load(gz_file, "a.csv.gz", "id,qty\n1,5\n2,-1\n", "p3", "t")
    assert (o.inserted, o.rejected) == (1, 1)
    assert _q(f"SELECT reason FROM {pl.REJECT_TABLE}") == "CHECK"


def test_bad_value_is_rejected(gz_file):
    _t("p4", "t", "id int primary key, n int")
    o = _load(gz_file, "a.csv.gz", "id,n\n1,10\n2,abc\n", "p4", "t")
    assert (o.inserted, o.rejected) == (1, 1)
    assert _q(f"SELECT reason FROM {pl.REJECT_TABLE}") == "BAD_VALUE"


def test_alternate_key_conflict_is_rejected_not_updated(gz_file):
    _t("p5", "t", "id int primary key, code text unique, v text")
    _load(gz_file, "a.csv.gz", "id,code,v\n1,A,x\n", "p5", "t")
    o = _load(gz_file, "b.csv.gz", "id,code,v\n2,A,y\n3,B,z\n", "p5", "t")
    assert (o.status, o.inserted, o.rejected) == ("SUCCESS", 1, 1)
    assert _q("SELECT v FROM p5.t WHERE id=1") == "x"


def test_alternate_key_duplicate_inside_file(gz_file):
    _t("p6", "t", "id int primary key, code text unique")
    o = _load(gz_file, "a.csv.gz", "id,code\n1,A\n2,A\n", "p6", "t")
    assert o.status == "SUCCESS" and o.inserted + o.rejected + o.duplicates == 2
    assert _q("SELECT count(*) FROM p6.t") == "1"


def test_foreign_key_missing_is_rejected(gz_file):
    _t("p7", "parent", "id int primary key")
    c.run_psql("INSERT INTO p7.parent VALUES (1)")
    _t("p7", "child", "id int primary key, pid int references p7.parent(id)")
    o = _load(gz_file, "a.csv.gz", "id,pid\n1,1\n2,99\n", "p7", "child")
    assert (o.inserted, o.rejected) == (1, 1)
    assert _q(f"SELECT reason FROM {pl.REJECT_TABLE}") == "FK_MISSING"


@pytest.mark.parametrize("mode", ["replica", "disable"])
def test_triggers_are_skipped_and_restored(gz_file, mode):
    _t("p8", "t", "id int primary key, v text, hits int default 0")
    c.run_psql("CREATE OR REPLACE FUNCTION p8.bump() RETURNS trigger LANGUAGE plpgsql AS $$ "
               "BEGIN NEW.hits := coalesce(NEW.hits,0)+100; RETURN NEW; END $$; "
               "CREATE TRIGGER trg_bump BEFORE INSERT OR UPDATE ON p8.t FOR EACH ROW EXECUTE FUNCTION p8.bump();")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n", "p8", "t", trigger_mode=mode)
    assert o.status == "SUCCESS"
    assert _q("SELECT hits FROM p8.t WHERE id=1") == "0"                       # trigger did not fire
    assert _q("SELECT tgenabled FROM pg_trigger WHERE tgname='trg_bump'") == "O"   # and is enabled again
    c.run_psql("INSERT INTO p8.t(id) VALUES (2)")
    assert _q("SELECT hits FROM p8.t WHERE id=2") == "100"


def test_file_fails_at_reject_limit_and_rolls_back(gz_file):
    _t("p9", "t", "id int primary key, v text not null")
    body = "id,v\n" + "".join(f"{i},\n" for i in range(10)) + "100,ok\n"
    o = _load(gz_file, "a.csv.gz", body, "p9", "t", max_rejects=10)
    assert o.status == "FAILED" and "Too many rejected rows" in o.error
    assert _q("SELECT count(*) FROM p9.t") == "0"
    assert _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE}") == "0"
    assert int(_q(f"SELECT count(*) FROM {pl.REJECT_TABLE}")) >= 10                 # kept for diagnosis
    # 9 rejects is below the limit -> file succeeds
    body = "id,v\n" + "".join(f"{i},\n" for i in range(9)) + "100,ok\n"
    o = _load(gz_file, "b.csv.gz", body, "p9", "t", max_rejects=10)
    assert (o.status, o.rejected, o.inserted) == ("SUCCESS", 9, 1)


def test_default_never_fails_a_file_for_rejected_rows(gz_file):
    assert o6.DEFAULT_MAX_REJECTS == 0
    _t("pa", "t", "id int primary key, v text not null")
    body = "id,v\n" + "".join(f"{i},\n" for i in range(20)) + "100,ok\n"
    o = _load(gz_file, "a.csv.gz", body, "pa", "t")
    assert (o.status, o.rejected, o.inserted) == ("SUCCESS", 20, 1)
    body = "id,v\n" + "".join(f"{i},\n" for i in range(20))
    o = _load(gz_file, "b.csv.gz", body, "pa", "t")
    assert (o.status, o.rejected) == ("SUCCESS", 20)


def test_fast_bulk_on_empty_constraint_free_table(gz_file):
    _t("pb", "t", "a int, b text")
    o = _load(gz_file, "a.csv.gz", "a,b\n1,x\n2,y\n", "pb", "t", fast_bulk=True)
    assert (o.status, o.rows) == ("SUCCESS", 2)
    assert _q("SELECT count(*) FROM pb.t") == "2"


def test_only_rows_that_differ_are_updated(gz_file):
    _t("pc", "t", "id int primary key, v text, n int, modifieddate timestamp, modifiedby text")
    c.run_psql("CREATE OR REPLACE FUNCTION pc.touch() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN NEW.v := 'trigger'; RETURN NEW; END $$; "
               "CREATE TRIGGER trg_touch BEFORE UPDATE ON pc.t FOR EACH ROW EXECUTE FUNCTION pc.touch();")
    o = _load(gz_file, "a.csv.gz", "id,v,n\n1,a,1\n2,b,2\n3,c,3\n", "pc", "t")
    assert (o.inserted, o.updated, o.unchanged) == (3, 0, 0)
    first = _q("SELECT modifieddate FROM pc.t WHERE id=1")
    o = _load(gz_file, "b.csv.gz", "id,v,n\n1,a,1\n2,CHANGED,2\n3,c,3\n4,d,4\n", "pc", "t")
    assert (o.status, o.inserted, o.updated, o.unchanged) == ("SUCCESS", 1, 1, 2)
    assert o.read == o.inserted + o.updated + o.unchanged + o.rejected + o.duplicates
    assert _q("SELECT modifieddate FROM pc.t WHERE id=1") == first          # unchanged row not touched
    assert _q("SELECT modifiedby FROM pc.t WHERE id=2") == c.PGUSER          # tool-set audit value on the changed row
    assert _q("SELECT v FROM pc.t WHERE id=2") == "CHANGED"


def test_modifieddate_from_the_file_counts_as_a_change(gz_file):
    _t("pd", "t", "id int primary key, v text, modifieddate timestamp")
    _load(gz_file, "a.csv.gz", "id,v,modifieddate\n1,a,2020-01-01 00:00:00\n", "pd", "t")
    o = _load(gz_file, "b.csv.gz", "id,v,modifieddate\n1,a,2021-01-01 00:00:00\n", "pd", "t")
    assert (o.updated, o.unchanged) == (1, 0)
    assert _q("SELECT modifieddate FROM pd.t") == "2021-01-01 00:00:00"
    o = _load(gz_file, "c.csv.gz", "id,v,modifieddate\n1,a,2021-01-01 00:00:00\n", "pd", "t")
    assert (o.updated, o.unchanged) == (0, 1)


def test_counts_balance_on_a_partitioned_table(gz_file):
    c.run_psql('CREATE SCHEMA IF NOT EXISTS pe; CREATE TABLE pe.t (id int, d int, v text, PRIMARY KEY (id, d)) PARTITION BY RANGE (d); '
               'CREATE TABLE pe.t1 PARTITION OF pe.t FOR VALUES FROM (0) TO (100);')
    o = _load(gz_file, "a.csv.gz", "id,d,v\n1,5,a\n2,6,b\n", "pe", "t")
    assert (o.status, o.inserted) == ("SUCCESS", 2), o.error
    o = _load(gz_file, "b.csv.gz", "id,d,v\n1,5,a\n2,6,CH\n3,7,c\n", "pe", "t")
    assert (o.status, o.inserted, o.updated, o.unchanged) == ("SUCCESS", 1, 1, 1), o.error


# ---------------------------------------------------------------- fast bulk eligibility (5.4.1)
def test_fast_bulk_allows_not_null_and_identity_columns(gz_file):
    _t("pf", "t", "id bigint GENERATED BY DEFAULT AS IDENTITY NOT NULL, v text NOT NULL, n int")
    o = _load(gz_file, "a.csv.gz", "id,v,n\n1,a,1\n2,b,2\n", "pf", "t", fast_bulk=True)
    assert (o.status, o.path, o.rows) == ("SUCCESS", "fast bulk", 2)
    assert _q("SELECT count(*) FROM pf.t") == "2"
    # a NULL in a NOT NULL column fails the whole file (COPY enforces it); nothing is loaded
    _t("pf", "t2", "id bigint GENERATED BY DEFAULT AS IDENTITY NOT NULL, v text NOT NULL, n int")
    o = _load(gz_file, "b.csv.gz", "id,v,n\n3,c,3\n4,,4\n", "pf", "t2", fast_bulk=True)
    assert o.status == "FAILED" and "null value" in o.error.lower()
    assert _q("SELECT count(*) FROM pf.t2") == "0"


@pytest.mark.parametrize("ddl,why", [
    ("id int primary key, v text", "primary key"),
    ("id int, v text, CONSTRAINT ck CHECK (id > 0)", "CHECK"),
])
def test_fast_bulk_skip_reason_is_logged_and_staged_load_used(gz_file, caplog, ddl, why):
    _t("pg", "t", ddl)
    with caplog.at_level("WARNING"):
        o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n", "pg", "t", fast_bulk=True)
    assert o.status == "SUCCESS" and o.path == "staged"
    assert any("--fast-bulk skipped" in r.message and why in r.message for r in caplog.records)


def test_fast_bulk_into_a_bare_table_that_already_holds_rows(gz_file, caplog):
    _t("ph", "t", "id int, v text")
    c.run_psql("INSERT INTO ph.t VALUES (0, 'x'), (0, 'y')")
    with caplog.at_level("WARNING"):
        o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n3,c\n", "ph", "t", fast_bulk=True)
    assert (o.status, o.path, o.rows, o.inserted) == ("SUCCESS", "fast bulk", 3, 3)          # rows of THIS file, not the table
    assert _q("SELECT count(*) FROM ph.t") == "5"
    assert not any("--fast-bulk skipped" in r.message or "not empty" in r.message for r in caplog.records)
    assert _q(f"SELECT loaded_rows FROM {c.LOAD_LOG_TABLE}") == "3"


@pytest.mark.parametrize("name,ddl,extra_sql,expect", [
    ("pk", "id int primary key, v text", "", "primary key"),
    ("uq", "id int, v text, CONSTRAINT uq_t UNIQUE (id)", "", "unique constraint uq_t"),
    ("fk", "id int, pid int", "CREATE TABLE {s}.parent (id int); ALTER TABLE {s}.parent ADD CONSTRAINT parent_pk PRIMARY KEY (id); "
                              "ALTER TABLE {s}.t ADD CONSTRAINT fk_t FOREIGN KEY (pid) REFERENCES {s}.parent(id)", "foreign key fk_t"),
    ("ck", "id int, v text, CONSTRAINT ck_t CHECK (id > 0)", "", "CHECK constraint ck_t"),
    ("ix", "id int, v text", "CREATE INDEX idx_x ON {s}.t (v)", "index idx_x"),
    ("pix", "id int, v text", "CREATE INDEX idx_p ON {s}.t (v) WHERE id > 0", "index idx_p (partial)"),
    ("eix", "id int, v text", "CREATE INDEX idx_e ON {s}.t (lower(v))", "index idx_e (expression)"),
    ("trg", "id int, v text", "CREATE FUNCTION {s}.f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; "
                              "CREATE TRIGGER trg_t BEFORE INSERT ON {s}.t FOR EACH ROW EXECUTE FUNCTION {s}.f()", "trigger trg_t"),
    ("dtrg", "id int, v text", "CREATE FUNCTION {s}.f() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$; "
                               "CREATE TRIGGER trg_d BEFORE INSERT ON {s}.t FOR EACH ROW EXECUTE FUNCTION {s}.f(); "
                               "ALTER TABLE {s}.t DISABLE TRIGGER trg_d", "trigger trg_d (disabled)"),
    ("alw", "id int GENERATED ALWAYS AS IDENTITY, v text", "", "GENERATED ALWAYS identity column id"),
])
def test_each_blocker_alone_sends_the_file_to_the_staged_path_and_is_named(gz_file, caplog, name, ddl, extra_sql, expect):
    schema = f"pb_{name}"
    _t(schema, "t", ddl)
    if extra_sql:
        c.run_psql(extra_sql.format(s=schema))
    body = "id,v\n1,a\n" if name != "fk" else "id,pid\n1,\n"
    with caplog.at_level("WARNING"):
        o = _load(gz_file, "a.csv.gz", body, schema, "t", fast_bulk=True)
    assert o.path == "staged", (o.status, o.error)
    msgs = [r.message for r in caplog.records if "--fast-bulk skipped" in r.message]
    assert msgs and expect in msgs[0], msgs


def test_not_null_identity_by_default_and_serial_do_not_block(gz_file):
    _t("pq", "t", "id bigint GENERATED BY DEFAULT AS IDENTITY NOT NULL, s serial, v text NOT NULL, n int DEFAULT 5")
    o = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n", "pq", "t", fast_bulk=True)
    assert (o.status, o.path, o.rows) == ("SUCCESS", "fast bulk", 2), o.error
    assert _q("SELECT string_agg(s::text || ':' || n, ',' ORDER BY id) FROM pq.t") == "1:5,2:5"


def test_two_part_files_of_one_bare_table_both_use_fast_bulk_in_parallel(pg_db, gz_file, tmp_path, monkeypatch):
    c.run_psql("CREATE SCHEMA pr; CREATE TABLE pr.parts (id int, v text)")
    (tmp_path / "reports").mkdir()
    monkeypatch.setattr(o6, "ORACLE_REPORTS_DIR", tmp_path / "reports")
    rows = []
    for n, (lo, hi) in enumerate([(1, 3001), (3001, 5001)], 1):
        p = gz_file(f"parts_{n}.csv.gz", "id,v\n" + "".join(f"{i},v{i}\n" for i in range(lo, hi)))
        rows.append({"load_order_rank": n, "owner": "PR", "table_name": "PARTS", "target_schema": "pr", "target_table": "parts",
                     "file_format": "gzip", "size_bytes": p.stat().st_size, "size_mb": 0.01, "uri": str(p), "filename": p.name,
                     "s3_last_modified": "", "s3_etag": "", "s3_size": ""})
    import csv
    out = tmp_path / "outputs"
    out.mkdir()
    with open(out / "oracle_02_s3_file_map.csv", "w", newline="") as fh:
        w = csv.DictWriter(fh, fieldnames=list(rows[0]))
        w.writeheader()
        w.writerows(rows)
    monkeypatch.setattr(o6, "ORACLE_OUTPUTS_DIR", out)
    assert o6.run_stream_load(workers=2, fast_bulk=True) is True
    assert _q("SELECT count(*) FROM pr.parts") == "5000"
    assert _q(f"SELECT string_agg(loaded_rows::text, ',' ORDER BY loaded_rows) FROM {c.LOAD_LOG_TABLE}") == "2000,3000"
    import openpyxl
    rep = sorted((tmp_path / "reports").glob("*.xlsx"))
    if rep:
        ws = openpyxl.load_workbook(rep[-1], read_only=True)["File_Execution_Details"]
        data = list(ws.iter_rows(values_only=True))
        paths = {r[data[0].index("load_path")] for r in data[1:]}
        assert paths == {"fast bulk"}


def test_a_bad_row_fails_only_its_fast_bulk_file_and_a_retry_works(gz_file):
    _t("ps", "t", "id int NOT NULL, v text")
    ok = _load(gz_file, "a.csv.gz", "id,v\n1,a\n2,b\n", "ps", "t", fast_bulk=True)
    assert (ok.status, ok.path) == ("SUCCESS", "fast bulk")
    bad = _load(gz_file, "b.csv.gz", "id,v\n3,c\n,d\n4,e\n", "ps", "t", fast_bulk=True)
    assert bad.status == "FAILED"
    assert _q("SELECT count(*) FROM ps.t") == "2"                                          # nothing of the bad file
    assert _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE} WHERE status = 'SUCCESS'") == "1"
    retry = _load(gz_file, "b2.csv.gz", "id,v\n3,c\n4,e\n", "ps", "t", fast_bulk=True)
    assert (retry.status, retry.path, retry.rows) == ("SUCCESS", "fast bulk", 2)
    assert _q("SELECT count(*) FROM ps.t") == "4"


def test_a_partitioned_parent_with_an_index_on_a_partition_is_not_bare(gz_file, caplog):
    c.run_psql("CREATE SCHEMA pt; CREATE TABLE pt.t (id int, d int) PARTITION BY RANGE (d); "
               "CREATE TABLE pt.t1 PARTITION OF pt.t FOR VALUES FROM (0) TO (100); CREATE INDEX idx_child ON pt.t1 (id)")
    with caplog.at_level("WARNING"):
        o = _load(gz_file, "a.csv.gz", "id,d\n1,5\n", "pt", "t", fast_bulk=True)
    assert o.path == "staged"
    assert any("index idx_child on t1" in r.message for r in caplog.records)
    c.run_psql("CREATE TABLE pt.u (id int, d int) PARTITION BY RANGE (d); CREATE TABLE pt.u1 PARTITION OF pt.u FOR VALUES FROM (0) TO (100)")
    o = _load(gz_file, "b.csv.gz", "id,d\n1,5\n", "pt", "u", fast_bulk=True)              # bare partitioned table: fast
    assert (o.path, o.rows) == ("fast bulk", 1)


# ---------------------------------------------------------------- chunked staged load (5.4.1)
def _chunked(gz_file, name, text, schema, table, rows=3, **kw):
    kw.setdefault("delta_rows", 0)            # these tests are about the one-transaction chunked path (delta batches: test_delta_load.py)
    return _load(gz_file, name, text, schema, table, chunk_rows=rows, chunk_min_mb=0, **kw)


def test_chunked_load_matches_the_single_pass_result(gz_file):
    body = "id,v,n\n" + "".join(f"{i},v{i},{i}\n" for i in range(1, 11))
    _t("pi", "single", "id int primary key, v text, n int")
    _t("pi", "chunk", "id int primary key, v text, n int")
    a = _load(gz_file, "a.csv.gz", body, "pi", "single")
    b = _chunked(gz_file, "b.csv.gz", body, "pi", "chunk")
    assert (a.path, b.path) == ("staged", "staged, chunked")
    assert (a.inserted, a.updated, a.read) == (b.inserted, b.updated, b.read) == (10, 0, 10)
    assert _q("SELECT string_agg(id || v, ',' ORDER BY id) FROM pi.single") == _q("SELECT string_agg(id || v, ',' ORDER BY id) FROM pi.chunk")
    # second delivery: some rows changed, some identical -> counts add up across chunks
    body2 = "id,v,n\n" + "".join(f"{i},{'new' if i % 4 == 0 else 'v' + str(i)},{i}\n" for i in range(1, 11))
    b = _chunked(gz_file, "c.csv.gz", body2, "pi", "chunk")
    assert (b.inserted, b.updated, b.unchanged, b.read) == (0, 2, 8, 10)
    assert b.read == b.inserted + b.updated + b.unchanged + b.rejected + b.duplicates


def test_chunked_load_handles_quoted_newlines_across_chunk_edges(gz_file):
    _t("pj", "t", "id int primary key, v text")
    rows = [f'{i},"line one {i}\nline two {i}"\n' for i in range(1, 8)]
    o = _chunked(gz_file, "a.csv.gz", "id,v\n" + "".join(rows), "pj", "t", rows=2)
    assert (o.status, o.inserted) == ("SUCCESS", 7), o.error
    assert _q("SELECT replace(v, chr(10), '|') FROM pj.t WHERE id = 5") == "line one 5|line two 5"


def test_chunked_load_rejects_and_reconciles_across_chunks(gz_file):
    _t("pk", "t", "id int primary key, v text not null, n int")
    body = "id,v,n\n1,a,1\n2,,2\n3,c,x\n4,d,4\n5,e,5\n6,,6\n7,g,7\n"
    o = _chunked(gz_file, "a.csv.gz", body, "pk", "t", rows=3)
    assert (o.status, o.inserted, o.rejected, o.read) == ("SUCCESS", 4, 3, 7), o.error
    assert _q(f"SELECT string_agg(row_no || ':' || reason, ',' ORDER BY row_no) FROM {pl.REJECT_TABLE}") == "2:NOT_NULL,3:BAD_VALUE,6:NOT_NULL"


def test_chunked_duplicate_key_across_chunks_updates_instead_of_dropping(gz_file):
    _t("pl", "t", "id int primary key, v text")
    o = _chunked(gz_file, "a.csv.gz", "id,v\n1,first\n2,b\n3,c\n1,second\n", "pl", "t", rows=2)
    assert o.status == "SUCCESS" and o.read == o.inserted + o.updated + o.unchanged + o.rejected + o.duplicates
    assert _q("SELECT v FROM pl.t WHERE id = 1") == "second"                           # last row wins, as in the single pass


def test_chunked_reject_limit_counts_all_chunks_and_rolls_everything_back(gz_file):
    _t("pm", "t", "id int primary key, v text not null")
    body = "id,v\n" + "".join(f"{i},\n" for i in range(1, 7)) + "100,ok\n"
    o = _chunked(gz_file, "a.csv.gz", body, "pm", "t", rows=2, max_rejects=5)
    assert o.status == "FAILED" and "Too many rejected rows" in o.error
    assert _q("SELECT count(*) FROM pm.t") == "0"
    assert _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE}") == "0"


def test_chunked_load_of_a_truncated_stream_commits_nothing(pg_db, tmp_path):
    import gzip
    _t("pn", "t", "a int primary key, b int")
    good = gzip.compress(("a,b\n" + "".join(f"{i},{i}\n" for i in range(20000))).encode())
    bad = tmp_path / "bad.csv.gz"
    bad.write_bytes(good[: len(good) // 2])
    o = o6.load_single_file(_job(bad, "pn", "t"), worker_id=1, chunk_rows=1000, chunk_min_mb=0, delta_rows=0)
    assert o.status == "FAILED"
    assert _q("SELECT count(*) FROM pn.t") == "0" and _q(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE}") == "0"


# ---------------------------------------------------------------- a row with several violations is ONE rejected row (5.4.2)
def test_row_with_several_violations_is_counted_once(gz_file):
    _t("po", "t", "id int primary key, a text not null, b text not null, n int check (n > 0)")
    body = "id,a,b,n\n1,ok,ok,1\n2,,,-5\n3,x,,1\n4,ok,ok,2\n"        # row 2 breaks a, b and the CHECK; row 3 breaks b
    o = _load(gz_file, "a.csv.gz", body, "po", "t")
    assert (o.status, o.read, o.inserted, o.rejected) == ("SUCCESS", 4, 2, 2), o.error
    assert o.read == o.inserted + o.updated + o.unchanged + o.rejected + o.duplicates
    assert _q(f"SELECT count(*) FROM {pl.REJECT_TABLE} WHERE row_no = 2") == "3"             # every reason is still listed
    assert _q(f"SELECT count(DISTINCT row_no) FROM {pl.REJECT_TABLE}") == "2"


def test_row_with_several_violations_is_counted_once_when_chunked(gz_file):
    _t("pp", "t", "id int primary key, a text not null, b text not null")
    body = "id,a,b\n1,,\n2,x,y\n3,,\n4,x,y\n5,,\n"
    o = _chunked(gz_file, "a.csv.gz", body, "pp", "t", rows=2)
    assert (o.status, o.read, o.inserted, o.rejected) == ("SUCCESS", 5, 2, 3), o.error


# ---------------------------------------------------------------- cluster staging (5.6.0)
from pathlib import Path as _P                                                                    # noqa: E402
from sweep_loadpipe import (StageNames, choose_staging, staging_settings, stage_schema_needed)    # noqa: E402

GOLDEN = _P(__file__).parent / "data" / "golden_oracle_staged_temp.sql"


def _golden_meta():
    cols = {"id": {"type": "integer", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
            "v": {"type": "text", "notnull": False, "hasdef": False, "identity": "", "generated": ""},
            "n": {"type": "numeric(10,2)", "notnull": False, "hasdef": False, "identity": "", "generated": ""},
            "ref": {"type": "integer", "notnull": False, "hasdef": False, "identity": "", "generated": ""},
            "code": {"type": "character varying(5)", "notnull": False, "hasdef": False, "identity": "", "generated": ""},
            "modifieddate": {"type": "timestamp without time zone", "notnull": False, "hasdef": True, "identity": "", "generated": ""}}
    meta = {"table": "t", "columns": cols,
            "keys": [{"name": "t_pkey", "primary": True, "cols": ["id"]}, {"name": "uq_code", "primary": False, "cols": ["code"]}],
            "checks": [{"name": "ck_n", "expr": "n > 0", "cols": ["n"]}],
            "fks": [{"name": "fk_ref", "parent": "s1.parent", "self_ref": False, "cols": ["ref"], "parent_cols": ["id"]}],
            "triggers": ["trg_a"], "indexes": [], "all_triggers": []}
    hdr = ["id", "v", "n", "ref", "code"]
    plan, problem = pl.plan_load(meta, hdr)
    assert not problem
    return meta, hdr, plan


def test_temp_mode_sql_is_byte_identical_to_the_pre_5_6_golden_file():
    meta, hdr, plan = _golden_meta()
    out = []
    for mode in ("replica", "disable"):
        out.append("-- single pass, trigger mode " + mode)
        out.append(pl.build_staged_script("s1", "t", hdr, "CMD", meta, plan, mode, 5, "s3://b/f.csv.gz", "LOG;"))
    out += ["-- chunked pieces", pl.staged_prologue("s1", "t", hdr, meta, "replica"), pl.copy_from_stdin(hdr),
            pl.staged_chunk("s1", "t", hdr, meta, plan, 5, 2), pl.staged_epilogue("s1", "t", meta, "replica", "s3://b/f.csv.gz", "LOG;"),
            "-- fast", pl.build_fast_script("s1", "t", hdr, "CMD", meta, "replica", "LOG;")]
    assert "\n".join(out) == GOLDEN.read_text()
    assert pl.build_staged_script("s1", "t", hdr, "CMD", meta, plan, "replica", 5, "u", "LOG;", StageNames("temp")) == \
        pl.build_staged_script("s1", "t", hdr, "CMD", meta, plan, "replica", 5, "u", "LOG;")


def test_cluster_mode_tables_are_unlogged_qualified_unique_and_dropped_at_the_end():
    meta, hdr, plan = _golden_meta()
    a, b = StageNames("cluster"), StageNames("cluster")
    assert a.token != b.token and len(a.token) <= 8 and a.raw != b.raw and a.stg != b.stg and a.existing != b.existing
    sql = pl.build_staged_script("s1", "t", hdr, "CMD", meta, plan, "replica", 5, "u", "LOG;", a)
    assert f'CREATE UNLOGGED TABLE "sweep_stage"."_raw_{a.token}" (_row_no bigint GENERATED ALWAYS AS IDENTITY' in sql
    assert f'CREATE UNLOGGED TABLE "sweep_stage"."_stg_{a.token}" AS SELECT' in sql
    assert f'CREATE UNLOGGED TABLE "sweep_stage"."_existing_{a.token}" AS SELECT' in sql
    assert "CREATE TEMP TABLE _c " in sql and "CREATE TEMP TABLE _rej " in sql                    # the small ones stay TEMP
    stage_creates = [ln for ln in sql.splitlines() if "UNLOGGED" in ln]
    assert stage_creates and not any("ON COMMIT" in ln for ln in stage_creates)
    assert not any(t in sql for t in (" _raw ", " _stg ", " _existing ")) or "TEMP TABLE _raw" not in sql
    tail = sql[sql.rindex("DROP TABLE IF EXISTS"):]
    assert tail.index(f'"_raw_{a.token}"') >= 0 and tail.index("COMMIT;") > tail.index("DROP TABLE IF EXISTS")
    assert f'"_stg_{b.token}"' not in sql                                                         # two tokens never collide
    assert StageNames("temp").drop_sql() == ""


def test_choose_staging_and_settings():
    assert choose_staging("auto", 256, 4600)[0] == "cluster" and choose_staging("auto", 256, 255.9)[0] == "temp"
    assert choose_staging("auto", 256, 256)[0] == "cluster" and choose_staging("temp", 256, 9999)[0] == "temp"
    assert choose_staging("cluster", 256, 1)[0] == "cluster"
    assert staging_settings(None, None, env={}) == ("auto", 256.0)
    assert staging_settings(None, None, env={"SWEEP_STAGING": "temp", "SWEEP_STAGING_MIN_MB": "100"}) == ("temp", 100.0)
    assert staging_settings("cluster", 5, env={"SWEEP_STAGING": "temp", "SWEEP_STAGING_MIN_MB": "100"}) == ("cluster", 5.0)   # flag wins
    with pytest.raises(ValueError):
        staging_settings("disk", None, env={})
    assert stage_schema_needed("auto", 256, [1, 300]) and not stage_schema_needed("auto", 256, [1, 255])
    assert stage_schema_needed("cluster", 256, []) and not stage_schema_needed("temp", 256, [9999])


def _no_stage_tables():
    return _q("SELECT count(*) FROM pg_class WHERE relnamespace = to_regnamespace('sweep_stage') AND relkind IN ('r','p')")


@pytest.mark.parametrize("chunked", [False, True])
def test_cluster_staging_gives_the_same_result_as_temp_and_leaves_nothing_behind(gz_file, chunked):
    c.run_psql("CREATE SCHEMA IF NOT EXISTS sweep_stage")
    body = "id,v,n\n" + "".join(f"{i},v{i},{i}\n" for i in range(1, 11)) + "3,again,3\n"
    results = {}
    for mode in ("temp", "cluster"):
        _t("pu", f"t_{mode}_{int(chunked)}", "id int primary key, v text, n int")
        o = _load(gz_file, f"{mode}.csv.gz", body, "pu", f"t_{mode}_{int(chunked)}", staging=mode, staging_min_mb=256,
                  **({"chunk_rows": 3, "chunk_min_mb": 0, "delta_rows": 0} if chunked else {}))
        assert o.status == "SUCCESS", o.error
        results[mode] = (o.inserted, o.updated, o.unchanged, o.rejected, o.duplicates, o.read,
                         _q(f"SELECT string_agg(id || v, ',' ORDER BY id) FROM pu.t_{mode}_{int(chunked)}"), o.staging)
    assert results["temp"][:7] == results["cluster"][:7]
    assert (results["temp"][7], results["cluster"][7]) == ("temp", "cluster")
    assert _no_stage_tables() == "0"
    assert _q("SELECT count(*) FROM sweep_ctl.ddl_history WHERE object_identity LIKE 'sweep_stage.%' OR query_text LIKE '%sweep_stage%'") == "0"


@pytest.mark.parametrize("chunked", [False, True])
def test_a_failing_cluster_staged_file_leaves_no_staging_table(gz_file, chunked):
    c.run_psql("CREATE SCHEMA IF NOT EXISTS sweep_stage")
    _t("pv", "t", "id int primary key, v text not null")
    body = "id,v\n" + "".join(f"{i},\n" for i in range(1, 7)) + "100,ok\n"
    o = _load(gz_file, "a.csv.gz", body, "pv", "t", staging="cluster", max_rejects=4,
              **({"chunk_rows": 2, "chunk_min_mb": 0, "delta_rows": 0} if chunked else {}))
    assert o.status == "FAILED" and "Too many rejected rows" in o.error
    assert _no_stage_tables() == "0" and _q("SELECT count(*) FROM pv.t") == "0"


def test_the_stage_schema_check_and_cleanup_command(pg_db, capsys):
    import sweep
    from sweep_loadpipe import ensure_stage_schema
    ensure_stage_schema()                                                                          # creates it, role has access
    assert _q("SELECT to_regnamespace('sweep_stage') IS NOT NULL") == "t"
    c.run_psql("CREATE UNLOGGED TABLE sweep_stage._raw_dead (a int); INSERT INTO sweep_stage._raw_dead SELECT generate_series(1, 1000)")
    import argparse
    assert sweep.cmd_cleanup_stage(argparse.Namespace(dry_run=True, lock_timeout="2s")) == 1
    assert _no_stage_tables() == "1"                                                               # dry run drops nothing
    assert sweep.cmd_cleanup_stage(argparse.Namespace(dry_run=False, lock_timeout="2s")) == 0
    assert _no_stage_tables() == "0" and "dropped _raw_dead" in capsys.readouterr().out
    assert sweep.cmd_cleanup_stage(argparse.Namespace(dry_run=False, lock_timeout="2s")) == 0     # nothing left: exit 0
    assert sweep.cmd_cleanup_stage(argparse.Namespace(dry_run=False, lock_timeout="two seconds")) == 2


# ---------------------------------------------------------------- index probes (5.8.0 fix)
def test_parent_indexed_is_true_for_a_valid_unique_index_and_false_when_it_is_invalid():
    _t("pw", "parent", "id int, v text")
    c.run_psql("ALTER TABLE pw.parent ADD CONSTRAINT parent_pk PRIMARY KEY (id)")
    _t("pw", "child", "id int primary key, pid int")
    c.run_psql("ALTER TABLE pw.child ADD CONSTRAINT fk_child FOREIGN KEY (pid) REFERENCES pw.parent(id)")
    assert pl.load_table_meta("pw", "child")["fks"][0]["parent_indexed"] is True
    c.run_psql("UPDATE pg_index SET indisvalid = false WHERE indexrelid = 'pw.parent_pk'::regclass")
    assert pl.load_table_meta("pw", "child")["fks"][0]["parent_indexed"] is False


def test_a_partitioned_table_with_unique_indexes_only_on_partitions_is_reported(gz_file, caplog):
    c.run_psql("CREATE SCHEMA IF NOT EXISTS px; DROP TABLE IF EXISTS px.t CASCADE; "
               "CREATE TABLE px.t (id int, d int, v text) PARTITION BY RANGE (d); "
               "CREATE TABLE px.t1 PARTITION OF px.t FOR VALUES FROM (0) TO (100); CREATE UNIQUE INDEX uq_child ON px.t1 (id, d)")
    meta_ = pl.load_table_meta("px", "t")
    plan, _ = pl.plan_load(meta_, ["id", "d", "v"])
    assert plan["arbiter"] is None                                           # no valid unique index on the parent
    _, warnings = pl.probe_notes(meta_, plan)
    assert len(warnings) == 1 and "no valid unique index on the parent; 1 partition(s) have one" in warnings[0] and "uq_child" in warnings[0]
    with caplog.at_level("WARNING"):
        o = _load(gz_file, "a.csv.gz", "id,d,v\n1,5,a\n", "px", "t")
    assert o.status == "SUCCESS" and sum("cannot be pre-checked" in r.message for r in caplog.records) == 1


def test_the_loader_logs_the_guarded_probes_once_per_file(gz_file, caplog):
    c.run_psql("CREATE SCHEMA IF NOT EXISTS py; DROP TABLE IF EXISTS py.child, py.parent CASCADE; "
               "CREATE TABLE py.parent (id int PRIMARY KEY); INSERT INTO py.parent VALUES (1); "
               "CREATE TABLE py.child (id int PRIMARY KEY, code text UNIQUE, pid int REFERENCES py.parent(id))")
    with caplog.at_level("INFO"):
        o = _load(gz_file, "a.csv.gz", "id,code,pid\n1,a,1\n2,b,1\n3,c,9\n", "py", "child", chunk_rows=2, chunk_min_mb=0, delta_rows=0)
    assert (o.status, o.inserted, o.rejected) == ("SUCCESS", 2, 1), o.error
    lines = [r.message for r in caplog.records if "index-probe guard:" in r.message]
    assert len(lines) == 1 and "FK child_pid_fkey (parent indexed)" in lines[0] and "alt key child_code_key" in lines[0] and "primary key" in lines[0]


def test_guarded_probes_use_the_target_index_no_hash_or_merge_join_and_no_temp_files(pg_db):
    from sweep_loadpipe import probe_guard_begin, probe_guard_end
    c.run_psql("CREATE SCHEMA IF NOT EXISTS pz; DROP TABLE IF EXISTS pz.t, pz.parent CASCADE; "
               "CREATE TABLE pz.parent (id int PRIMARY KEY); INSERT INTO pz.parent SELECT generate_series(1, 20000); "
               "CREATE TABLE pz.t (id int, d int, code text, pid int, UNIQUE (code, d), PRIMARY KEY (id, d)) PARTITION BY RANGE (d); "
               "CREATE TABLE pz.t1 PARTITION OF pz.t FOR VALUES FROM (0) TO (50); CREATE TABLE pz.t2 PARTITION OF pz.t FOR VALUES FROM (50) TO (100); "
               "INSERT INTO pz.t SELECT g, g % 100, 'c' || g, g FROM generate_series(1, 20000) g")
    script = (
        "\\set ON_ERROR_STOP on\n\\pset tuples_only on\n\\pset format unaligned\nBEGIN;\n"
        "CREATE TEMP TABLE _stg AS SELECT g AS id, g % 100 AS d, 'c' || (g + 5) AS code, g AS pid, g AS _row_no FROM generate_series(1, 100000) g;\n"
        "ANALYZE _stg;\n" + probe_guard_begin() +
        "EXPLAIN (COSTS OFF) SELECT s._row_no FROM _stg s JOIN pz.t t ON t.code = s.code AND t.d = s.d WHERE (t.id, t.d) IS DISTINCT FROM (s.id, s.d);\n"
        "EXPLAIN (COSTS OFF) SELECT s._row_no FROM _stg s WHERE NOT EXISTS (SELECT 1 FROM pz.parent p WHERE p.id = s.pid);\n"
        "EXPLAIN (COSTS OFF) SELECT s.id FROM _stg s WHERE EXISTS (SELECT 1 FROM pz.t t WHERE t.id = s.id AND t.d = s.d);\n"
        + probe_guard_end() + "ROLLBACK;\n")
    res = c.run_psql_script(script)
    assert res.returncode == 0, res.stderr
    assert "Hash Join" not in res.stdout and "Merge Join" not in res.stdout and "Hash Anti Join" not in res.stdout \
        and "Hash Semi Join" not in res.stdout and "Merge Anti Join" not in res.stdout and "Merge Semi Join" not in res.stdout, res.stdout
    assert "Index" in res.stdout                                                             # probes go through the target's indexes
    before = int(_q("SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()"))
    ok = c.run_psql_script(script.replace("EXPLAIN (COSTS OFF) ", "").replace("\\pset tuples_only on\n", "\\pset tuples_only on\n"))
    assert ok.returncode == 0, ok.stderr
    assert int(_q("SELECT temp_bytes FROM pg_stat_database WHERE datname = current_database()")) - before < 50 * 1024 * 1024   # no pgsql_tmp spill
