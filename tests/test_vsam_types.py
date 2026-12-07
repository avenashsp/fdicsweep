"""VSAM column types: standard mapping, varchar(n) for X(n) / integer COMP-3 and DISPLAY fields, widening to the longest value, no date conversion."""
import pandas as pd

from vsam.common_copybook import sql_type
from vsam.vsam_03_type_gate import detect_type_overrides, profile_source, validate_types


def meta(name, sql_type, field=None):
    return {"col_name": name, "header": name, "field_name": field or name.upper(), "sql_type": sql_type, "is_filler": "NO"}


def test_integer_comp3_and_display_fields_are_varchar_and_the_rest_keeps_the_standard_mapping():
    assert sql_type("X(5)", "") == "varchar(5)" and sql_type("A(3)", "") == "varchar(3)"
    assert sql_type("9(7)", "") == "varchar(7)" and sql_type("9(18)", "DISPLAY") == "varchar(18)"
    assert sql_type("S9(7)", "") == "varchar(7)" and sql_type("9(5)V99", "") == "numeric(7,2)"
    assert sql_type("9(7)", "COMP") == "integer" and sql_type("S9(4)", "COMP") == "smallint" and sql_type("9(9)", "COMP") == "bigint"
    assert sql_type("9(5)", "COMP-3") == "varchar(5)" and sql_type("S9(5)V9(2)", "COMP-3") == "numeric(7,2)"
    assert sql_type("S9(07)", "COMP-3") == "varchar(7)" and sql_type("S9(07)", "COMPUTATIONAL-3") == "varchar(7)"   # STMTDT / STARTDT style fields
    assert sql_type("S9(7)", "COMP") == "integer" and sql_type("S9(7)V99", "") == "numeric(9,2)"


def test_varchar_columns_are_widened_to_the_exact_longest_value():
    df = pd.DataFrame({"code": ["AB", "CD", "EF"], "acct": ["0001234", "12345678", "0000001"], "note": ["x" * 14, "y", "z"],
                       "name": ["Al", "Barbara", ""], "empty": ["", "", ""], "padded": ["abc   ", "de", "f"]})
    ov = detect_type_overrides(df, [meta("code", "varchar(2)"), meta("acct", "varchar(7)"), meta("note", "varchar(10)"),
                                    meta("name", "varchar(10)"), meta("empty", "varchar(5)"), meta("padded", "varchar(3)")])
    assert ov == {"acct": "varchar(8)", "note": "varchar(14)"}          # no char(n), no +4; trailing spaces do not count


def test_dates_are_never_converted_whatever_the_column_name():
    df = pd.DataFrame({"audit_dt": ["1240101", "0000000"], "open_date": ["2024-01-01", "x"], "n": ["1", "2"]})
    ov = detect_type_overrides(df, [meta("audit_dt", "varchar(7)"), meta("open_date", "varchar(10)"), meta("n", "numeric(1,0)")])
    assert ov == {}


def test_wrong_type_data_is_reported_not_rewritten_as_text():
    df = pd.DataFrame({"amount": ["12.5", "n/a"], "qty": ["1", "2"]})
    m = [meta("amount", "numeric(7,2)"), meta("qty", "smallint")]
    ov = detect_type_overrides(df, m)
    assert ov == {}
    bad = validate_types(df, m, ov)
    assert [b["col_name"] for b in bad] == ["amount"] and bad[0]["bad_count"] == 1


def test_agiletic_is_treated_like_every_other_company(tmp_path):
    f = tmp_path / "FDICSWP_AGILETIC_THING_FLAT_20240101.csv"
    f.write_text("acct,open_dt,note\n1,1240101,hello\n2,1240102,hi\n")
    cols = [meta("acct", "numeric(5,0)"), meta("open_dt", "varchar(7)"), meta("note", "varchar(3)")]
    res = profile_source("AGILETIC|THING", [{"full_path": str(f), "s3_filename": f.name}], ["acct"], ["bcs"], cols,
                         cb_key="THING", force_pk=True)
    assert not any("AGILETIC" in i for i in res["issues"])
    types = {c_["col_name"]: c_["sql_type"] for c_ in res["columns"]}
    assert types == {"acct": "numeric(5,0)", "open_dt": "varchar(7)", "note": "varchar(5)"}   # note widened to its longest value
    assert res["pk_cols"] == ["acct"] and res["pk_valid"] and "date_formats" not in res


def test_a_file_without_a_copybook_gets_text_columns_and_no_key(tmp_path):
    f = tmp_path / "FDICSWP_AGILETIC_NOCB_FLAT_20240101.csv"
    f.write_text("id,amount,close_date\n1,5,20240101\n2,6,20240102\n")
    res = profile_source("AGILETIC|NOCB", [{"full_path": str(f), "s3_filename": f.name}], [], ["bcs"], [], force_pk=True)
    types = {c_["col_name"]: c_["sql_type"] for c_ in res["columns"]}
    assert types == {"id": "text", "amount": "text", "close_date": "text"}
    assert res["pk_cols"] == [] and not res["pk_valid"] and not res.get("candidate_pk_cols")
