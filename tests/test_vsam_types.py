"""VSAM column types: standard mapping, date columns (names, formats, sentinels), char/varchar, no inference."""
import pandas as pd
import pytest

import sweep_common as c
from vsam.common_dates import DATE_FORMATS, detect_format, is_date_name, is_sentinel, parse_value, usable_values
from vsam.vsam_03_type_gate import detect_type_overrides, profile_source, validate_types


def ser(*vals):
    return pd.Series(list(vals))


# ---------------------------------------------------------------------------- date column names
@pytest.mark.parametrize("name,expected", [
    ("AUDIT_DT", True), ("ACCT_DATE_OPEN", True), ("TRANS_DATE", True), ("audit-dt", True), ("DT_OPEN", True), ("DATE_X", True),
    ("b_date", True), ("DATETIME", False), ("UPDATED", False), ("CANDIDATE", False), ("ADT", False), ("DTE", False), ("b_korg", False),
])
def test_date_column_names_use_word_boundaries_only(name, expected):
    assert is_date_name(name) is expected


def test_the_copybook_field_name_counts_too():
    assert is_date_name("col7", "ACH-EFF-DT") and not is_date_name("col7", "ACH-EFF-AMT")


# ---------------------------------------------------------------------------- formats and sentinels
@pytest.mark.parametrize("fmt,value,expected", [
    ("CYYMMDD", "1240101", "2024-01-01"), ("CYYMMDD", "0990115", "1999-01-15"), ("CYYMMDD", "1000101", "2000-01-01"),
    ("YYYYDDD", "2024060", "2024-02-29"), ("YYYYDDD", "2024366", "2024-12-31"),
    ("YYYYMMDD", "20240229", "2024-02-29"),
    ("YYMMDD", "490101", "2049-01-01"), ("YYMMDD", "500101", "1950-01-01"), ("YYMMDD", "991231", "1999-12-31"),
    ("YYYY_MM_DD", "2024_03_05", "2024-03-05"), ("YYYY-MM-DD", "2024-03-05", "2024-03-05"), ("YYYY/MM/DD", "2024/03/05", "2024-03-05"),
    ("MM/DD/YYYY", "03/05/2024", "2024-03-05"), ("ISO_TS", "2024-03-05 10:11:12", "2024-03-05 10:11:12"),
    ("ISO_TS", "2024-03-05T10:11:12.5", "2024-03-05 10:11:12.500000"),
])
def test_every_listed_format_converts_to_a_timestamp(fmt, value, expected):
    assert str(parse_value(fmt, value)) == (expected if len(expected) > 10 else expected + " 00:00:00")


@pytest.mark.parametrize("fmt,value", [
    ("CYYMMDD", "2240101"), ("CYYMMDD", "1241301"), ("YYYYDDD", "2023366"), ("YYYYDDD", "2024000"), ("YYYYMMDD", "20230229"),
    ("YYMMDD", "991301"), ("YYYY-MM-DD", "2024-02-30"), ("MM/DD/YYYY", "13/01/2024"), ("YYYY-MM-DD", "24-01-01"),
])
def test_invalid_dates_do_not_parse(fmt, value):
    assert parse_value(fmt, value) is None


@pytest.mark.parametrize("value", ["000000", "999999", "0000000", "9999999", "00000000", "99999999", "0000-00-00", "9999-99-99",
                                   "0000_00_00", "00/00/0000", "99/99/9999", "0", "9"])
def test_sentinel_dates(value):
    assert is_sentinel(value)


@pytest.mark.parametrize("value", ["", "20240101", "9999-12-31", "99991231", "2024-01-01", "0001-01-01", "abc"])
def test_real_values_are_not_sentinels(value):
    assert not is_sentinel(value)


@pytest.mark.parametrize("values,fmt", [
    (["1240101", "0990115", "0000000"], "CYYMMDD"),                 # sentinels ignored
    (["2024060", "2025001"], "YYYYDDD"),
    (["1999999"], None),                                          # fits no format
    (["20240101", "99999999", ""], "YYYYMMDD"),
    (["240101", "991231"], "YYMMDD"),
    (["2024_01_01"], "YYYY_MM_DD"), (["2024-01-01"], "YYYY-MM-DD"), (["2024/01/01"], "YYYY/MM/DD"), (["01/31/2024"], "MM/DD/YYYY"),
    (["2024-01-01 10:00:00", "2024-01-02 11:12:13.25"], "ISO_TS"),
    (["20240101", "2024-01-01"], None),                           # two formats in one column: no single format
    (["20240101", "oops"], None),
    (["0000000", "9999999"], None),                               # nothing usable
])
def test_one_format_must_fit_every_usable_value(values, fmt):
    assert detect_format(ser(*values))[0] == fmt


def test_seven_digit_ambiguity_prefers_cyymmdd_but_yyyyddd_wins_when_cyymmdd_does_not_fit():
    assert detect_format(ser("1991231"))[0] == "CYYMMDD"           # both fit: mainframe convention
    assert detect_format(ser("1991231", "2024366"))[0] == "YYYYDDD"  # 2024366 is not a CYYMMDD


def test_usable_values_drop_sentinels_and_blanks():
    assert list(usable_values(ser(" 20240101 ", "99999999", None, "", "0000-00-00"))) == ["20240101"]


# ---------------------------------------------------------------------------- type decisions of Step 03
def meta(name, sql_type, field=None):
    return {"col_name": name, "header": name, "field_name": field or name.upper(), "sql_type": sql_type, "is_filler": "NO"}


def test_date_named_column_becomes_timestamp_and_the_format_is_recorded():
    df = pd.DataFrame({"audit_dt": ["1240101", "1240102", "0000000"], "amount": ["1", "2", "3"]})
    ov, fm, issues = detect_type_overrides(df, [meta("audit_dt", "numeric(7,0)"), meta("amount", "numeric(3,0)")])
    assert ov == {"audit_dt": "timestamp"} and fm == {"audit_dt": "CYYMMDD"} and issues == []


def test_date_named_column_with_an_unlisted_or_invalid_format_keeps_its_copybook_type():
    df = pd.DataFrame({"open_date": ["20240101", "20241345"], "other_dt": ["Jan 1 2024", "Jan 2 2024"]})
    ov, fm, issues = detect_type_overrides(df, [meta("open_date", "numeric(8,0)"), meta("other_dt", "text")])
    assert ov == {} and fm == {}
    assert {i["col_name"] for i in issues} == {"open_date", "other_dt"} and all(i["bad_count"] >= 1 for i in issues)


def test_a_column_without_a_date_name_is_never_converted_even_if_it_looks_like_a_date():
    df = pd.DataFrame({"created": ["2024-01-01", "2024-01-02"], "eff_dt_x": ["2024-01-01", "2024-01-02"]})
    ov, fm, _ = detect_type_overrides(df, [meta("created", "varchar(10)"), meta("eff_dt_x", "varchar(10)")])
    assert ov.get("created") != "timestamp" and "created" not in fm       # no DATE / DT token in the name: only char(10) from the data
    assert ov["eff_dt_x"] == "timestamp" and fm["eff_dt_x"] == "YYYY-MM-DD"   # the DT token makes eff_dt_x a date column


def test_char_when_every_value_has_exactly_n_characters_otherwise_varchar_and_longer_values_widen():
    df = pd.DataFrame({"code": ["AB", "CD", "EF"], "name": ["Al", "Barbara", ""], "note": ["x" * 14, "y", "z"], "empty": ["", "", ""]})
    ov, _, _ = detect_type_overrides(df, [meta("code", "varchar(2)"), meta("name", "varchar(10)"), meta("note", "varchar(10)"),
                                          meta("empty", "varchar(5)")])
    assert ov == {"code": "char(2)", "note": "varchar(18)"}              # name stays varchar(10); nothing inferred for the empty one


def test_wrong_type_data_is_reported_not_rewritten_as_text():
    df = pd.DataFrame({"amount": ["12.5", "n/a"], "qty": ["1", "2"]})
    m = [meta("amount", "numeric(7,2)"), meta("qty", "smallint")]
    ov, _, _ = detect_type_overrides(df, m)
    assert ov == {}                                                       # no text fallback
    bad = validate_types(df, m, ov)
    assert [b["col_name"] for b in bad] == ["amount"] and bad[0]["bad_count"] == 1


def test_agiletic_is_treated_like_every_other_company(tmp_path):
    f = tmp_path / "FDICSWP_AGILETIC_THING_FLAT_20240101.csv"
    f.write_text("acct,open_dt,note\n1,1240101,hello\n2,1240102,hi\n")
    cols = [meta("acct", "numeric(5,0)"), meta("open_dt", "numeric(7,0)"), meta("note", "varchar(10)")]
    res = profile_source("AGILETIC|THING", [{"full_path": str(f), "s3_filename": f.name}], ["acct"], ["bcs"], cols,
                         cb_key="THING")
    assert not any("AGILETIC" in i for i in res["issues"])               # no inference branch any more
    types = {c_["col_name"]: c_["sql_type"] for c_ in res["columns"]}
    assert types == {"acct": "numeric(5,0)", "open_dt": "timestamp", "note": "varchar(10)"}
    assert res["pk_cols"] == ["acct"] and res["pk_valid"] and res["date_formats"] == {"open_dt": "CYYMMDD"}


def test_a_file_without_a_copybook_gets_text_columns_and_no_key(tmp_path):
    f = tmp_path / "FDICSWP_AGILETIC_NOCB_FLAT_20240101.csv"
    f.write_text("id,amount,close_date\n1,5,20240101\n2,6,20240102\n")
    res = profile_source("AGILETIC|NOCB", [{"full_path": str(f), "s3_filename": f.name}], [], ["bcs"], [])
    types = {c_["col_name"]: c_["sql_type"] for c_ in res["columns"]}
    assert types == {"id": "text", "amount": "text", "close_date": "timestamp"}      # nothing inferred, only the date-named column
    assert res["pk_cols"] == [] and not res["pk_valid"] and res.get("candidate_pk_cols")   # a candidate is only reported


# ---------------------------------------------------------------------------- SQL functions agree with Python
@pytest.mark.integration
def test_sql_date_conversion_matches_python(pg_db):
    from vsam.vsam_06_pipeline import HELPERS
    c.run_psql(HELPERS.replace("pg_temp.", "public."))
    samples = {
        "CYYMMDD": ["1240101", "0990115", "1000101", "1241301", "2240101", "0000000"],
        "YYYYDDD": ["2024060", "2024366", "2023366", "2024000", "1999365"],
        "YYYYMMDD": ["20240229", "20230229", "20241301", "00000000"],
        "YYMMDD": ["490101", "500101", "991231", "991301", "000000"],
        "YYYY_MM_DD": ["2024_03_05", "2024_02_30"], "YYYY-MM-DD": ["2024-03-05", "2024-02-30"],
        "YYYY/MM/DD": ["2024/03/05", "2024/13/05"], "MM/DD/YYYY": ["03/05/2024", "13/05/2024", "00/00/0000"],
        "ISO_TS": ["2024-03-05 10:11:12", "2024-03-05T10:11:12.5", "2024-03-05 25:00:00"],
    }
    assert set(samples) == set(DATE_FORMATS)
    for fmt, values in samples.items():
        for v in values:
            lit = c.lit(v)
            sql_ok = c.run_psql(f"SELECT public.sw_ts_ok({lit}, '{fmt}')", tuples_only=True).strip() == "t"
            py = parse_value(fmt, v)
            assert sql_ok == (py is not None), (fmt, v)
            if py is not None:
                got = c.run_psql(f"SELECT public.sw_iso({lit}, '{fmt}')::timestamp", tuples_only=True).strip()
                assert pd.Timestamp(got) == py, (fmt, v, got, py)
            assert (c.run_psql(f"SELECT public.sw_dsent({lit})", tuples_only=True).strip() == "t") == is_sentinel(v), v
