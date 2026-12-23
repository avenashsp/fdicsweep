"""Oracle Step 06 --rejects-only: the rows of sweep_ctl.load_rejects are loaded again, without the S3 file."""
import subprocess
import sys
from pathlib import Path

import pytest

import sweep_common as c
from oracle import oracle_06_load_data as o6
from oracle import oracle_06_pipeline as pl
from oracle import oracle_06_reject_reload as rr

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parent.parent


@pytest.fixture(autouse=True)
def _fresh(pg_db, monkeypatch, tmp_path):
    o6.META_CACHE.clear()
    pl.ensure_reject_table()
    c.run_psql(f"TRUNCATE {pl.REJECT_TABLE}")
    c.run_psql('CREATE SCHEMA IF NOT EXISTS rr; DROP TABLE IF EXISTS rr.child, rr.parent CASCADE; '
               'CREATE TABLE rr.parent (id int PRIMARY KEY); '
               'CREATE TABLE rr.child (id int PRIMARY KEY, pid int REFERENCES rr.parent (id), v text);')
    monkeypatch.setattr(rr, "ORACLE_REPORTS_DIR", tmp_path)
    yield


def _q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def _load_child(gz_file, name, text):
    p = gz_file(name, text)
    o6.META_CACHE.clear()
    job = {"uri": str(p), "target_schema": "rr", "target_table": "child", "size_bytes": p.stat().st_size, "size_mb": 0.01,
           "filename": p.name, "file_format": "gzip"}
    out = o6.load_single_file(job, worker_id=1)
    assert out.status == "SUCCESS", out.error
    return out


def _rejects():
    return _q(f"SELECT coalesce(string_agg(row_data ->> 'id' || ':' || reason, ',' ORDER BY id), '') FROM {pl.REJECT_TABLE}")


BODY = "id,pid,v\n1,10,a\n2,10,b\n3,20,c\n4,30,d\n"        # parents 10, 20, 30 are missing: every row is rejected FK_MISSING


def test_rows_that_load_again_leave_load_rejects_and_the_rest_stays(gz_file):
    _load_child(gz_file, "c.csv.gz", BODY)
    assert _rejects() == "1:FK_MISSING,2:FK_MISSING,3:FK_MISSING,4:FK_MISSING" and _q("SELECT count(*) FROM rr.child") == "0"
    c.run_psql("INSERT INTO rr.parent VALUES (10), (20)")                                      # the cause is fixed for two parents
    assert rr.run_reject_reload(tables={"RR.CHILD"}, trigger_mode="replica")
    assert _q("SELECT string_agg(id || ':' || pid || ':' || v, ',' ORDER BY id) FROM rr.child") == "1:10:a,2:10:b,3:20:c"
    assert _rejects() == "4:FK_MISSING"                                                          # the row whose parent is still missing stays
    c.run_psql("INSERT INTO rr.parent VALUES (30)")
    assert rr.run_reject_reload(trigger_mode="replica")                                        # no filter at all
    assert _q("SELECT count(*) FROM rr.child") == "4" and _rejects() == ""


def test_a_row_whose_key_exists_is_skipped_unless_overwrite_existing(gz_file):
    _load_child(gz_file, "c.csv.gz", "id,pid,v\n5,10,old\n")
    c.run_psql("INSERT INTO rr.parent VALUES (10); INSERT INTO rr.child VALUES (5, 10, 'newer')")     # a later load put id 5 in
    assert rr.run_reject_reload(trigger_mode="replica")
    assert _q("SELECT v FROM rr.child WHERE id = 5") == "newer" and _rejects() == "5:FK_MISSING"      # skipped, untouched, still listed
    assert rr.run_reject_reload(overwrite_existing=True, trigger_mode="replica")
    assert _q("SELECT v FROM rr.child WHERE id = 5") == "old" and _rejects() == ""


def test_dry_run_filters_and_the_rows_that_are_never_reloaded(gz_file):
    _load_child(gz_file, "c.csv.gz", BODY)
    c.run_psql("INSERT INTO rr.parent VALUES (10), (20), (30)")
    assert rr.run_reject_reload(dry_run=True) and _q("SELECT count(*) FROM rr.child") == "0" and len(_rejects().split(",")) == 4
    assert rr.run_reject_reload(reasons=["CHECK"], trigger_mode="replica")                     # no rejects of that reason: nothing happens
    assert _q("SELECT count(*) FROM rr.child") == "0"
    assert rr.run_reject_reload(reasons=["DUP_IN_FILE"], trigger_mode="replica") and _q("SELECT count(*) FROM rr.child") == "0"
    assert rr.run_reject_reload(exclude_tables={"CHILD"}, trigger_mode="replica") and _q("SELECT count(*) FROM rr.child") == "0"
    assert rr.run_reject_reload(filename="other.csv.gz", trigger_mode="replica") and _q("SELECT count(*) FROM rr.child") == "0"
    c.run_psql(f"UPDATE {pl.REJECT_TABLE} SET file_status = 'FILE_FAILED' WHERE row_data ->> 'id' = '1'")   # rolled-back file: sample only
    assert rr.run_reject_reload(filename="c.csv.gz", reasons=["FK_MISSING"], trigger_mode="replica")
    assert _q("SELECT string_agg(id::text, ',' ORDER BY id) FROM rr.child") == "2,3,4" and _rejects() == "1:FK_MISSING"


def test_a_newer_reject_of_the_same_key_wins_and_the_older_one_is_dropped(gz_file):
    _load_child(gz_file, "a.csv.gz", "id,pid,v\n7,10,first\n")
    _load_child(gz_file, "b.csv.gz", "id,pid,v\n7,10,second\n")
    c.run_psql("INSERT INTO rr.parent VALUES (10)")
    assert rr.run_reject_reload(trigger_mode="replica")
    assert _q("SELECT v FROM rr.child WHERE id = 7") == "second" and _rejects() == ""


def test_the_reload_is_chunked_and_a_failure_changes_nothing(gz_file):
    _load_child(gz_file, "c.csv.gz", BODY)
    c.run_psql("INSERT INTO rr.parent VALUES (10), (20), (30)")
    assert rr.run_reject_reload(trigger_mode="replica", chunk_rows=2) and _q("SELECT count(*) FROM rr.child") == "4" and _rejects() == ""
    c.run_psql(f"DELETE FROM rr.child; INSERT INTO {pl.REJECT_TABLE} (uri, target_schema, target_table, row_no, reason, row_data) "
               "VALUES ('x', 'rr', 'child', 1, 'FK_MISSING', '{\"id\": \"9\", \"pid\": \"10\", \"v\": \"z\"}')")
    c.run_psql("DROP TABLE rr.child")
    assert rr.run_reject_reload(trigger_mode="replica") is False                              # the table is gone: reported, row stays
    assert _rejects() == "9:FK_MISSING"


def test_the_flags_are_exposed_on_oracle_load_data():
    out = subprocess.run([sys.executable, "sweep.py", "oracle", "load-data", "--help"], cwd=ROOT, capture_output=True, text=True).stdout
    assert "--rejects-only" in out and "--reject-reasons" in out and "--overwrite-existing" in out


def test_typed_values_come_back_exactly_and_a_failing_row_keeps_the_new_reason(gz_file):
    c.run_psql("DROP TABLE IF EXISTS rr.typed CASCADE; CREATE TABLE rr.typed (id int PRIMARY KEY, pid int REFERENCES rr.parent (id), "
               "amt numeric(10,2), d date, ts timestamp, ok boolean, note text NOT NULL)")
    p = gz_file("t.csv.gz", "id,pid,amt,d,ts,ok,note\n1,10,12.50,2024-03-01,2024-03-01 10:11:12,true,hello\n2,10,0.10,2024-03-02,2024-03-02 01:02:03,false,\n")
    o6.META_CACHE.clear()
    out = o6.load_single_file({"uri": str(p), "target_schema": "rr", "target_table": "typed", "size_bytes": p.stat().st_size,
                               "size_mb": 0.01, "filename": p.name, "file_format": "gzip"}, worker_id=1)
    assert out.status == "SUCCESS", out.error
    # row 1: FK_MISSING; row 2: FK_MISSING and NOT_NULL (one load_rejects row per reason)
    assert _q(f"SELECT string_agg(row_data ->> 'id' || ':' || reason, ',' ORDER BY row_data ->> 'id', reason) FROM {pl.REJECT_TABLE}") == "1:FK_MISSING,2:FK_MISSING,2:NOT_NULL"
    c.run_psql("INSERT INTO rr.parent VALUES (10)")
    assert rr.run_reject_reload(trigger_mode="replica")
    assert _q("SELECT amt || '|' || d || '|' || ts || '|' || ok || '|' || note FROM rr.typed WHERE id = 1") == "12.50|2024-03-01|2024-03-01 10:11:12|true|hello"
    # row 2 has an empty NOT NULL column: it stays, now with the NOT_NULL reason
    assert _q(f"SELECT row_data ->> 'id' || ':' || reason FROM {pl.REJECT_TABLE}") == "2:NOT_NULL"
