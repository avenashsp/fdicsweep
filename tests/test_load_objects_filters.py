"""Oracle Step 07 `load-obj`: --tables / --exclude-tables and the stall warning of a long object statement."""
import logging

import pytest

import sweep_common as c
from oracle import oracle_07_load_objects as lo

pytestmark = pytest.mark.integration


def _q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


@pytest.fixture()
def post_load(tmp_path, pg_db, monkeypatch):
    c.run_psql('CREATE SCHEMA IF NOT EXISTS lo_s; DROP TABLE IF EXISTS lo_s.t1, lo_s.t2, lo_s.t3 CASCADE; '
               'CREATE TABLE lo_s.t1 (id int); CREATE TABLE lo_s.t2 (id int); CREATE TABLE lo_s.t3 (id int);')
    (tmp_path / "lo_s_unique_and_pk.sql").write_text("".join(
        f'ALTER TABLE "lo_s"."{t}" ADD CONSTRAINT "pk_{t}" PRIMARY KEY ("id");\n' for t in ("t1", "t2", "t3")))
    monkeypatch.setattr(lo, "ORACLE_POST_LOAD_DIR", tmp_path)
    return tmp_path


def _pks():
    return _q("SELECT string_agg(conrelid::regclass::text, ',' ORDER BY 1) FROM pg_constraint WHERE contype = 'p' "
              "AND connamespace = 'lo_s'::regnamespace")


def test_tables_applies_the_key_of_one_table_only(post_load):
    assert lo.apply_post_load(stages_to_run=["pk"], schemas_filter={"lo_s"}, tables_filter={"t2"})
    assert _pks() == "lo_s.t2"


def test_schema_qualified_names_and_exclude_tables(post_load):
    assert lo.apply_post_load(stages_to_run=["pk"], schemas_filter={"lo_s"}, tables_filter={"lo_s.t1", "lo_s.t3", "t2"},
                              exclude_tables={"lo_s.t3"})
    assert _pks() == "lo_s.t1,lo_s.t2"
    # the rest follows later; what exists is skipped
    assert lo.apply_post_load(stages_to_run=["pk"], schemas_filter={"lo_s"})
    assert _pks() == "lo_s.t1,lo_s.t2,lo_s.t3"


def test_a_long_statement_logs_what_the_database_is_doing(monkeypatch, caplog, pg_db):
    caplog.set_level(logging.WARNING)
    monkeypatch.setattr(lo, "stall_seconds", lambda: 1)
    lo.run_object_statement("SELECT pg_sleep(2.5);", "-c statement_timeout=0", "PK pk_x on s.t")
    assert "PK pk_x on s.t: no progress for" in caplog.text and "Live SWEEP sessions" in caplog.text


def test_a_failing_statement_raises_with_the_database_error(pg_db):
    with pytest.raises(RuntimeError, match="does not exist"):
        lo.run_object_statement('ALTER TABLE lo_s.nope ADD CONSTRAINT x PRIMARY KEY (id);', "-c statement_timeout=0", "PK x")
