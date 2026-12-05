"""Automatic file retry (5.8.5): a transient network / server failure of a file load reloads the file from the start."""
import subprocess
import sys

import pytest

import sweep_common as c
from oracle import oracle_06_load_data as o6
from oracle import oracle_06_pipeline as pl


def cp(rc, err="", out=""):
    return subprocess.CompletedProcess(["psql"], rc, out, err)


# ---------------------------------------------------------------------------- which errors are transient
@pytest.mark.parametrize("err", [
    "data feed failed: source stream failed (exit 1): download failed: s3://b/k to - (\"Connection broken: ConnectionResetError(104, 'Connection reset by peer')\")\n\ngzip: stdin: unexpected end of file",
    "psql:<stdin>:2000077: FATAL:  terminating connection due to administrator command\npsql:<stdin>:2000077: SSL connection has been closed unexpectedly\npsql:<stdin>:2000077: error: connection to server was lost",
    "psql: error: connection to server at \"x\" failed: Connection refused",
    "server closed the connection unexpectedly",
])
def test_network_and_server_failures_are_transient(err):
    assert c.is_transient_load_error(err)


@pytest.mark.parametrize("err", [
    "ERROR:  Row count check failed: 10 rows read but 9 accounted for",
    "ERROR:  Too many rejected rows in a.csv.gz: 5 (limit 5). First: record 1 NOT_NULL",
    "ERROR:  duplicate key value violates unique constraint \"t_pkey\"",
    "ERROR:  invalid input syntax for type integer: \"x\"",
    "",
])
def test_data_errors_are_not_transient(err):
    assert not c.is_transient_load_error(err)


# ---------------------------------------------------------------------------- the retry loop
@pytest.fixture()
def no_wait(monkeypatch):
    sleeps = []
    monkeypatch.setattr(c.time, "sleep", sleeps.append)
    return sleeps


def test_a_transient_failure_is_retried_and_the_second_attempt_wins(no_wait):
    runs = []
    def attempt():
        runs.append(1)
        return cp(1, "data feed failed: Connection reset by peer") if len(runs) == 1 else cp(0, out="ok")
    res = c.run_load_with_retries(attempt, label="f", retries=2, wait=30)
    assert res.returncode == 0 and res.attempts == 2 and len(runs) == 2 and no_wait == [30]


def test_it_gives_up_after_the_configured_number_of_retries_with_growing_waits(no_wait):
    runs = []
    def attempt():
        runs.append(1)
        return cp(1, "connection to server was lost")
    res = c.run_load_with_retries(attempt, label="f", retries=2, wait=30)
    assert res.returncode == 1 and res.attempts == 3 and len(runs) == 3 and no_wait == [30, 60]


def test_data_errors_and_retries_zero_never_retry(no_wait):
    runs = []
    def data_err():
        runs.append(1)
        return cp(1, "ERROR:  Row count check failed")
    assert c.run_load_with_retries(data_err, label="f", retries=2, wait=1).attempts == 1 and len(runs) == 1
    runs.clear()
    def net_err():
        runs.append(1)
        return cp(1, "connection to server was lost")
    assert c.run_load_with_retries(net_err, label="f", retries=0, wait=1).attempts == 1 and len(runs) == 1 and not no_wait


def test_only_stderr_decides_stdout_row_data_is_ignored(no_wait):
    res = c.run_load_with_retries(lambda: cp(1, "ERROR:  boom", out="@@REJ_ROW@@ {'row': 'connection reset by peer'}"), label="f", retries=2, wait=1)
    assert res.attempts == 1 and not no_wait


def test_defaults_two_retries_thirty_seconds_and_env_overrides():
    code = "import sweep_common as c; print(c.FILE_RETRIES, c.FILE_RETRY_WAIT)"
    env = {k: v for k, v in __import__("os").environ.items() if not k.startswith("SWEEP_FILE_RETRY") and k != "SWEEP_FILE_RETRIES"}
    assert subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True).stdout.split() == ["2", "30"]
    env.update(SWEEP_FILE_RETRIES="5", SWEEP_FILE_RETRY_WAIT="7")
    assert subprocess.run([sys.executable, "-c", code], env=env, capture_output=True, text=True).stdout.split() == ["5", "7"]


# ---------------------------------------------------------------------------- real loads whose S3 stream breaks once
pytestmark_db = pytest.mark.integration


def _table(schema, table, ddl):
    c.run_psql(f'CREATE SCHEMA IF NOT EXISTS "{schema}"; DROP TABLE IF EXISTS "{schema}"."{table}" CASCADE; CREATE TABLE "{schema}"."{table}" ({ddl});')


def _flaky_script(tmp_path):
    """Streams the file, but the FIRST run dies half way with an S3-style error (a flag file remembers it)."""
    sh = tmp_path / "flaky.sh"
    sh.write_text('#!/bin/bash\nflag="$1"; f="$2"\nif [ -e "$flag" ]; then gzip -dc "$f"; exit 0; fi\ntouch "$flag"\n'
                  'gzip -dc "$f" | head -c 400\necho "download failed: Connection reset by peer" >&2\nexit 1\n')
    return sh


@pytest.mark.integration
def test_chunked_load_survives_one_broken_stream_and_loads_every_row_once(pg_db, gz_file, tmp_path, monkeypatch):
    monkeypatch.setattr(c, "FILE_RETRY_WAIT", 0)
    pl.ensure_reject_table()
    _table("rt1", "t", "id int primary key, v text")
    p = gz_file("a.csv.gz", "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 201)))
    sh, flag = _flaky_script(tmp_path), tmp_path / "flag"
    monkeypatch.setattr(o6, "stream_argv", lambda uri, region=None: ["bash", str(sh), str(flag), str(p)])
    o6.META_CACHE.clear()
    job = {"uri": str(p), "target_schema": "rt1", "target_table": "t", "size_bytes": p.stat().st_size, "size_mb": 0.01,
           "filename": p.name, "file_format": "gzip"}
    out = o6.load_single_file(job, worker_id=1, chunk_rows=50, chunk_min_mb=0, delta_rows=0)
    assert flag.exists()                                                           # the first attempt really failed
    assert (out.status, out.inserted, out.read) == ("SUCCESS", 200, 200), out.error
    assert c.run_psql("SELECT count(*) FROM rt1.t", tuples_only=True) == "200"
    assert c.run_psql(f"SELECT count(*) FROM {c.LOAD_LOG_TABLE} WHERE target_table = 't' AND status = 'SUCCESS'", tuples_only=True) == "1"


@pytest.mark.integration
def test_single_pass_load_survives_one_broken_stream(pg_db, gz_file, tmp_path, monkeypatch):
    monkeypatch.setattr(c, "FILE_RETRY_WAIT", 0)
    pl.ensure_reject_table()
    _table("rt2", "t", "id int primary key, v text")
    p = gz_file("a.csv.gz", "id,v\n" + "".join(f"{i},v{i}\n" for i in range(1, 201)))
    sh, flag = _flaky_script(tmp_path), tmp_path / "flag"
    monkeypatch.setattr(o6, "stream_program_literal", lambda uri, region=None: f"bash {sh} {flag} {p}")
    o6.META_CACHE.clear()
    job = {"uri": str(p), "target_schema": "rt2", "target_table": "t", "size_bytes": p.stat().st_size, "size_mb": 0.01,
           "filename": p.name, "file_format": "gzip"}
    out = o6.load_single_file(job, worker_id=1)
    assert flag.exists() and (out.status, out.inserted) == ("SUCCESS", 200), out.error
    assert c.run_psql("SELECT count(*) FROM rt2.t", tuples_only=True) == "200"


@pytest.mark.integration
def test_a_permanently_broken_stream_fails_after_the_retries_and_commits_nothing(pg_db, gz_file, tmp_path, monkeypatch):
    monkeypatch.setattr(c, "FILE_RETRY_WAIT", 0)
    monkeypatch.setattr(c, "FILE_RETRIES", 1)
    pl.ensure_reject_table()
    _table("rt3", "t", "id int primary key, v text")
    p = gz_file("a.csv.gz", "id,v\n1,a\n2,b\n")
    sh = tmp_path / "always.sh"
    sh.write_text('#!/bin/bash\necho "download failed: Connection reset by peer" >&2\nexit 1\n')
    monkeypatch.setattr(o6, "stream_argv", lambda uri, region=None: ["bash", str(sh)])
    o6.META_CACHE.clear()
    job = {"uri": str(p), "target_schema": "rt3", "target_table": "t", "size_bytes": p.stat().st_size, "size_mb": 0.01,
           "filename": p.name, "file_format": "gzip"}
    out = o6.load_single_file(job, worker_id=1, chunk_rows=1, chunk_min_mb=0, delta_rows=0)
    assert out.status == "FAILED" and "Connection reset" in out.error
    assert c.run_psql("SELECT count(*) FROM rt3.t", tuples_only=True) == "0"
