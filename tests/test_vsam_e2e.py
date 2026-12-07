"""
End-to-end VSAM pipeline (Steps 01-07) on a throw-away COPY of the repository, so real inputs/outputs of a
checkout are never touched. Needs PostgreSQL (skipped otherwise).

Scenario: headers that differ from the copybook in name and order, a keyed table, a keyless table fed by
full snapshots (the second snapshot replaces the first), and `--tbl-col copybook`.
"""
import csv
import gzip
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

import sweep_common as c

pytestmark = pytest.mark.integration
ROOT = Path(__file__).resolve().parent.parent
COPYBOOK = Path(__file__).parent / "data" / "copybooks"
STEPS = ["vsam_01_extract_copybooks", "vsam_02_inventory", "vsam_03_type_gate", "vsam_04_generate_ddl",
         "vsam_05_apply_ddl", "vsam_06_apply_obj", "vsam_07_load_data", "vsam_08_validate"]

ACH_COPYBOOK = """\
       01  ACH-REC.                                                     00010001
           05  ACH-KEY.                                                 00020001
               10  ACH-ACCT-NBR           PIC 9(9)    VALUE ZERO.       00030001
               10  ACH-KORG               PIC 9(4)    VALUE ZERO.       00040001
           05  ACH-DATA.                                                00050001
               10  ACH-AMT                PIC S9(7)V99 COMP-3.          00060001
               10  ACH-EFF-DT             PIC X(10)   VALUE SPACE.00070001
               10  ACH-STATUS-CD          PIC X(1)    VALUE SPACE.      00080001
               10  FILLER                 PIC X(20)                     00090001
                                          VALUE SPACE.                  00100001
"""


def write_csv(path, header, rows):
    with open(path, "w", newline="") as fh:
        w = csv.writer(fh)
        w.writerow(header)
        w.writerows(rows)


def set_pkeys(repo_dir, pkeys):
    """Fills the `pkey` column of the copybook_mapping sheet of the copy of the mapping workbook: {copybook: 'col1,col2'}."""
    import openpyxl
    path = repo_dir / "vsam" / "inputs" / "vsam_master_mapping.xlsx"
    wb = openpyxl.load_workbook(path)
    ws = wb["copybook_mapping"]
    head = [str(c.value).strip().lower() if c.value else "" for c in ws[1]]
    col = head.index("pkey") + 1
    for row in range(2, ws.max_row + 1):
        cb = str(ws.cell(row=row, column=head.index("copybook") + 1).value or "").upper()
        if cb in pkeys:
            ws.cell(row=row, column=col, value=pkeys[cb])
    wb.save(path)


@pytest.fixture()
def repo(tmp_path, pg_db):
    dst = tmp_path / "repo"
    shutil.copytree(ROOT, dst, ignore=shutil.ignore_patterns(
        ".git", "__pycache__", "outputs", "reports", "logs", ".pytest_cache", "tests", ".sweep_bg_jobs.json*", "sweep_latest.log"))
    (dst / "vsam" / "inputs" / "copybooks").mkdir(parents=True, exist_ok=True)
    for wb in ("vsam_master_mapping.xlsx", "vsam_master_overrides.xlsx"):          # the real inputs are not in the repository
        shutil.copy(ROOT / "tests" / "data" / wb, dst / "vsam" / "inputs" / wb)
    (dst / "vsam" / "inputs" / "copybooks" / "ACHFILE.txt").write_text(ACH_COPYBOOK)
    set_pkeys(dst, {"ACHFILE": "ach_acct_nbr,ach_korg", "BLKFUND": "blk_fund_id,blk_korg"})
    data = tmp_path / "data" / "batch"
    data.mkdir(parents=True)
    env = dict(os.environ, PGDATABASE=pg_db, VSAM_BASE=str(tmp_path / "data"), PYTHONPATH=str(dst),
               SWEEP_CONNECT_RETRIES="0")
    env.pop("VSAM_COPYBOOK_DIR", None)
    return dst, data, env


def run_steps(repo_dir, env, names, *extra):
    for name in names:
        args = [sys.executable, "-m", f"vsam.{name}"] + (list(extra) if name == "vsam_02_inventory" else [])
        r = subprocess.run(args, cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
        assert r.returncode == 0, f"{name} failed:\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}"


def q(sql):
    return c.run_psql(sql, tuples_only=True, unaligned=True)


def write_snapshot(data, stamp, ach_status, ach_ids, xref_prefix, xref_n):
    hdr = ["status_code", "b_korg", "amount", "account_number", "effective_date", "extra_note"]
    write_csv(data / f"FDICSWP_FDIC_ACHFILE_FLAT_{stamp}.csv", hdr,
              [[ach_status, "104" if i % 2 else "112", i * 1.5, 1000 + i, "2024-01-01", "n"] for i in ach_ids])
    write_csv(data / f"FDICSWP_SWP_BCSXREF_FLAT_{stamp}.csv", ["ref_id", "ref_name", "ref_date"],
              [[i, f"{xref_prefix}{i}", "2024-01-01"] for i in range(1, xref_n + 1)])


def test_headers_map_to_copybook_types_and_snapshots_replace_keyless_tables(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 41), "x", 20)
    run_steps(repo_dir, env, STEPS)

    cols = q("SELECT string_agg(column_name || ':' || data_type, ',' ORDER BY ordinal_position) FROM information_schema.columns "
             "WHERE table_schema = 'bss01104' AND table_name = 'stg_achfile_v' AND column_name NOT IN "
             "('createddate','createdby','modifieddate','modifiedby','createddate_m','createdby_m')")
    assert cols == ("status_code:character varying,b_korg:character varying,amount:numeric,account_number:character varying,"
                    "effective_date:character varying,extra_note:text")   # header names; copybook types (X(n) and unsigned 9(n) -> varchar,
                                                                           # COMP-3 -> numeric, no date / timestamp conversion)
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "20"
    import openpyxl
    report = sorted((repo_dir / "vsam" / "reports").glob("*vsam_07_load_data_report*.xlsx"))[-1]
    rows = list(openpyxl.load_workbook(report, read_only=True)["LoadSummary"].iter_rows(values_only=True))
    head = rows[0]
    ach = next(r for r in rows[1:] if r[head.index("tablename")] == "stg_achfile_v")
    assert ach[head.index("records loaded in mapped schema")] == "bss01104 = 20, bss01112 = 20"
    assert ach[head.index("records loaded in unmapped schema")] in (None, "")
    assert q("SELECT string_agg(a.attname, ',' ORDER BY a.attname) FROM pg_index i JOIN pg_attribute a ON a.attrelid = i.indrelid "
             "AND a.attnum = ANY(i.indkey) WHERE i.indrelid = 'bss01104.stg_achfile_v'::regclass AND i.indisprimary") == "account_number,b_korg"
    assert q("SELECT count(*) FROM pg_index WHERE indrelid = 'bcs.stg_bcsxref_rec_v'::regclass AND indisprimary") == "0"   # no key known
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "20"

    # newer full snapshots: keyed table upserts (nothing deleted), keyless table is replaced
    for f in data.glob("*20240101.csv"):
        f.unlink()
    write_snapshot(data, "20240201", "B", range(1, 31), "y", 25)
    run_steps(repo_dir, env, STEPS[1:])
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "20"
    assert q("SELECT string_agg(DISTINCT status_code, ',' ORDER BY status_code) FROM bss01104.stg_achfile_v") == "A,B"
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "25|y1"
    assert q("SELECT count(*) FROM information_schema.tables WHERE table_name LIKE '%__sweep_stg'") == "0"


def test_sheet_and_map_outputs_exist(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 11), "x", 5)
    run_steps(repo_dir, env, STEPS[:2])
    import openpyxl
    report = sorted((repo_dir / "vsam" / "reports").glob("*vsam_02_inventory_report*.xlsx"))[-1]
    wb = openpyxl.load_workbook(report, read_only=True)
    assert "ColumnMapping" in wb.sheetnames
    rows = list(wb["ColumnMapping"].iter_rows(values_only=True))
    assert rows[0][:8] == ("source_company", "source_filename", "latest_filename", "copybook_name", "header_position",
                           "header", "table_column", "copybook_field")
    mapped = {r[5]: r[7] for r in rows[1:] if r[1] == "ACHFILE" and r[5]}
    assert mapped["account_number"] == "ACH-ACCT-NBR" and mapped["status_code"] == "ACH-STATUS-CD"
    assert (repo_dir / "vsam" / "outputs" / "vsam_02_column_map.csv").exists()


def test_tbl_col_copybook_names_the_columns_after_the_copybook(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 21), "x", 5)
    run_steps(repo_dir, env, STEPS, "--tbl-col", "copybook")
    cols = q("SELECT string_agg(column_name, ',' ORDER BY ordinal_position) FROM information_schema.columns WHERE table_schema = 'bss01104' "
             "AND table_name = 'stg_achfile_v' AND column_name NOT LIKE 'created%' AND column_name NOT LIKE 'modified%'")
    assert cols == "ach_status_cd,ach_korg,ach_amt,ach_acct_nbr,ach_eff_dt,extra_note"
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v WHERE ach_amt IS NULL OR ach_eff_dt IS NULL") == "0"   # data followed the mapping


def test_wrong_type_value_is_rejected_the_column_keeps_its_copybook_type(repo):
    repo_dir, data, env = repo
    # 'amount' holds text although its copybook match is numeric: the column stays numeric, the row is rejected (BAD_VALUE)
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv",
              ["status_code", "b_korg", "amount", "account_number", "effective_date"],
              [["A", "104", "n/a", 1, "2024-01-01"], ["A", "112", "12.50", 2, "2024-01-01"]])
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT data_type FROM information_schema.columns WHERE table_schema = 'bss01104' AND table_name = 'stg_achfile_v' "
             "AND column_name = 'amount'") == "numeric"
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "0" and q("SELECT count(*) FROM bss01112.stg_achfile_v") == "1"
    assert q("SELECT reason || ': ' || detail FROM sweep_ctl.load_rejects WHERE target_table = 'stg_achfile_v'") == "BAD_VALUE: amount = 'n/a'"


def test_dates_stay_text_leading_zeros_are_kept_and_varchar_widens_to_the_longest_value(repo):
    repo_dir, data, env = repo
    # effective_date is X(10): values stay as they are (no timestamp, sentinels included); one is longer than 10 -> varchar(12)
    # account_number is 9(9): unsigned display -> varchar(9), leading zeros kept
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "0001001", "1240101", "n"], ["A", "104", "2.5", "0001002", "0000000", "n"],
        ["A", "104", "3.5", "0001003", "Jan 1 2024", "n"], ["A", "104", "4.5", "0001004", "2024-01-01 x", "n"]])
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT data_type || '(' || character_maximum_length || ')' FROM information_schema.columns WHERE table_schema = 'bss01104' "
             "AND table_name = 'stg_achfile_v' AND column_name = 'effective_date'") == "character varying(12)"
    assert q("SELECT string_agg(effective_date, ',' ORDER BY account_number) FROM bss01104.stg_achfile_v") == \
        "1240101,0000000,Jan 1 2024,2024-01-01 x"
    assert q("SELECT string_agg(account_number, ',' ORDER BY account_number) FROM bss01104.stg_achfile_v") == "0001001,0001002,0001003,0001004"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects") == "0"


def test_a_blank_pkey_means_no_key_and_nothing_is_detected(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 6), "x", 5)
    run_steps(repo_dir, env, STEPS[:2])
    import pandas as pd
    inv = pd.read_csv(repo_dir / "vsam" / "outputs" / "vsam_02_inventory.csv", dtype=str).fillna("")
    row = inv[inv["source_filename"] == "BCSXREF"].iloc[0]
    assert row["key_columns"] == "" and row["key_source"] == "NONE"          # blank pkey: keyless, no data-based guess
    assert "candidate_key_columns" not in inv.columns and "KEY_CANDIDATE_NOT_APPLIED" not in row["issues"]
    ach = inv[inv["source_filename"] == "ACHFILE"].iloc[0]
    assert ach["key_source"] == "COPYBOOK" and ach["key_columns"] == "account_number, b_korg"       # from the pkey column


def test_gzip_timestamped_file_names_are_accepted(repo):
    repo_dir, data, env = repo
    with gzip.open(data / "FDICSWP_SWP_BCSXREF_FLAT_20240201123015.csv.gz", "wt", newline="") as fh:
        csv.writer(fh).writerows([["ref_id", "ref_name"], [1, "a"], [2, "b"]])
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "2"


# ---------------------------------------------------------------------------- staged load (v5.4.0)
def run_step6(repo_dir, env, *extra):
    return subprocess.run([sys.executable, "-m", "vsam.vsam_07_load_data", *extra], cwd=repo_dir, env=env,
                          capture_output=True, text=True, timeout=300)


def load_summary(repo_dir):
    import openpyxl
    report = sorted((repo_dir / "vsam" / "reports").glob("*vsam_07_load_data_report*.xlsx"))[-1]
    rows = list(openpyxl.load_workbook(report, read_only=True)["LoadSummary"].iter_rows(values_only=True))
    head = rows[0]
    return {r[head.index("tablename")]: dict(zip(head, r)) for r in rows[1:]}


HDR = ["status_code", "b_korg", "amount", "account_number", "effective_date", "extra_note"]


def test_bad_rows_are_rejected_and_valid_rows_load(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "ok"], ["A", "112", "2.5", "1002", "2024-01-01", "ok"]])
    run_steps(repo_dir, env, STEPS)                                  # the first snapshot fixes the column types
    (data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv").unlink()
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240201.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "ok"],
        ["A", "112", "2.5", "1002", "9999-12-31", "far-future date is a real date"],
        ["A", "104", "3.5", "", "2024-01-01", "blank pk"],
        ["A", "104", "4.5", "999999999", "2024-01-01", "sentinel pk"],
        ["A", "104", "not-a-number", "1005", "2024-01-01", "bad amount"],
        ["", "", "", "", "", ""],
    ])
    run_steps(repo_dir, env, STEPS[1:7])
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "1"
    assert q("SELECT effective_date FROM bss01112.stg_achfile_v WHERE account_number = '1002'") == "9999-12-31"
    reasons = q("SELECT string_agg(reason || '=' || n, ',' ORDER BY reason) FROM (SELECT reason, count(*) n FROM sweep_ctl.load_rejects "
                "WHERE target_table = 'stg_achfile_v' GROUP BY reason) x")
    assert reasons == "ALL_NULL=1,BAD_VALUE=1,PK_BLANK=1,PK_SENTINEL=1"
    assert q("SELECT detail FROM sweep_ctl.load_rejects WHERE reason = 'BAD_VALUE'").startswith("amount = 'not-a-number'")
    ach = load_summary(repo_dir)["stg_achfile_v"]
    assert (ach["total recs"], ach["loaded recs"], ach["skipped recs"], ach["duplicates dropped"]) == (6, 2, 4, 0)
    assert (ach["inserted"], ach["updated"], ach["unchanged"]) == (0, 1, 1)
    assert ach["rejected by reason"] == "ALL_NULL = 1, BAD_VALUE = 1, PK_BLANK = 1, PK_SENTINEL = 1"
    assert ach["status"] == "SUCCESS"
    import openpyxl
    report = sorted((repo_dir / "vsam" / "reports").glob("*vsam_07_load_data_report*.xlsx"))[-1]
    wb = openpyxl.load_workbook(report, read_only=True)
    assert {"Reject_Summary", "Rejected_Rows"} <= set(wb.sheetnames)
    assert len(list(wb["Rejected_Rows"].iter_rows(values_only=True))) == 1 + 4                  # header + 4 rejected rows


def test_unchanged_files_are_skipped_and_changed_ones_reload(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 11), "x", 5)
    run_steps(repo_dir, env, STEPS[:7])
    first = q("SELECT string_agg(DISTINCT s3_etag, ',') FROM sweep_ctl.load_log WHERE s3_etag IS NOT NULL AND s3_last_modified IS NOT NULL AND s3_size > 0")
    assert first
    ach_logged = q("SELECT count(*) FROM sweep_ctl.load_log WHERE uri LIKE '%ACHFILE%' AND status = 'SUCCESS'")
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    # nothing changed: the keyed ACHFILE is skipped, the keyless BCSXREF is truncated and loaded again (every run)
    assert "Nothing to do" not in r.stdout + r.stderr
    assert q("SELECT count(*) FROM sweep_ctl.load_log WHERE uri LIKE '%ACHFILE%' AND status = 'SUCCESS'") == ach_logged
    # re-delivered file: same name, new content -> loaded again (keyed table: only that file's keys change)
    f = data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv"
    write_csv(f, HDR, [["B", "104", "9.5", "1001", "2024-01-01", "n"]])
    st = f.stat()
    os.utime(f, (st.st_atime + 5, st.st_mtime + 5))
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT status_code FROM bss01104.stg_achfile_v WHERE account_number = '1001'") == "B"
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "5"                # nothing deleted
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "5"                 # keyless table: reloaded, same rows


def test_a_failing_keyless_load_rolls_back_and_keeps_the_old_snapshot(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 6), "x", 5)
    run_steps(repo_dir, env, STEPS[:7])
    assert q("SELECT count(*) FROM bcs.stg_bcsxref_rec_v") == "5"
    q("ALTER TABLE bcs.stg_bcsxref_rec_v ALTER COLUMN ref_id TYPE integer USING ref_id::integer")      # a typed column to reject on
    for f in data.glob("*BCSXREF*"):
        f.unlink()
    write_csv(data / "FDICSWP_SWP_BCSXREF_FLAT_20240301.csv", ["ref_id", "ref_name", "ref_date"],
              [[1, "new", "2024-03-01"], [2, "new", "2024-03-01"], ["not-a-number", "new", "2024-03-01"]])
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    r = run_step6(repo_dir, env, "--max-rejects", "1")
    assert r.returncode != 0
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "5|x1"      # old snapshot untouched
    assert q("SELECT count(*) FROM sweep_ctl.load_log WHERE uri LIKE '%20240301%' AND status = 'SUCCESS'") == "0"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE file_status = 'FILE_FAILED'") == "1"
    # default (no reject limit): the valid rows load, the bad one is reported
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT count(*), min(ref_name) FROM bcs.stg_bcsxref_rec_v") == "2|new"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE reason = 'BAD_VALUE' AND file_status = 'LOADED'") == "1"


def test_duplicate_keys_in_a_file_load_the_last_row_and_reject_the_older_copies(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "first"], ["A", "104", "2.5", "1001", "2024-01-01", "last"]])
    run_steps(repo_dir, env, STEPS[:6])
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT count(*), min(extra_note) FROM bss01104.stg_achfile_v") == "1|last"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE reason = 'DUP_IN_FILE'") == "1"
    ach = load_summary(repo_dir)["stg_achfile_v"]
    assert (ach["total recs"], ach["inserted"], ach["duplicates dropped"]) == (2, 1, 1)


def test_a_key_column_missing_from_the_file_is_reported_and_the_table_stays_keyless(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", ["status_code", "b_korg", "amount", "effective_date", "extra_note"],
              [["A", "104", "1.5", "2024-01-01", "x"]])
    out = run_steps_collect(repo_dir, env, STEPS[:6])
    assert "not found in the file" in out["vsam_03_type_gate"]                         # Step 03 reports it
    assert summary_of(out["vsam_04_generate_ddl"])["pk errors (key column not in the table, key not planned)"] != "0"
    assert q(PK_SQL) == "0"                                                           # no key can be created: the table is keyless


def test_null_key_rows_are_rejected(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "ok"], ["A", "104", "2.5", "", "2024-01-01", "blank key"]])
    run_steps(repo_dir, env, STEPS[:6])
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "1"
    assert q("SELECT count(*) FROM sweep_ctl.load_rejects WHERE reason = 'PK_BLANK'") == "1"


def run_steps_collect(repo_dir, env, names, *extra):
    out = {}
    for name in names:
        args = [sys.executable, "-m", f"vsam.{name}"] + (list(extra) if name == "vsam_02_inventory" else [])
        r = subprocess.run(args, cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
        assert r.returncode == 0, f"{name} failed:\n{r.stdout[-2000:]}\n{r.stderr[-2000:]}"
        out[name] = r.stdout
    return out


def summary_of(stdout):
    """{label: value} of the SUMMARY block of a step log (headings are skipped)."""
    block = stdout[stdout.rindex("SUMMARY - "):]
    vals = {}
    for line in block.splitlines()[2:]:
        import re
        if re.search(r" \.{2,} ", line):
            label, _, value = line.strip().rpartition(" ")
            vals[label.rstrip(". ").strip()] = value
    return vals


def test_step_summaries_show_the_requested_fields_with_accurate_values(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 41), "x", 20)
    out = run_steps_collect(repo_dir, env, STEPS[:7])
    s1, s2, s3, s4, s5, s6, s7 = (summary_of(out[n]) for n in STEPS[:7])
    # STEP 1: one copybook, 6 fields (5 real + 1 filler), a composite key (ACH-KEY group)
    assert (s1["copybooks in inputs"], s1["total fields"], s1["- real"], s1["- filler"]) == ("1", "6", "5", "1")
    assert (s1["copybooks with keys"], s1["- single"], s1["- composite"], s1["copybooks without keys"]) == ("1", "0", "1", "0")
    # STEP 2: two files, both mapped; tables per schema, every listed schema is shown even with 0
    assert (s2["files in S3"], s2["files mapped"], s2["files not mapped"]) == ("2", "2", "0")
    assert s2["total file size"] and int(s2["total tables to be loaded with data"]) == 3
    for sch in ("bcs", "bss00098", "bss01001", "bss01104", "bss01105", "bss01108", "bss01110", "bss01112", "bss01115", "bss01116", "bss01120"):
        assert f"- {sch}" in s2, sch
    import pandas as pd
    lm = pd.read_csv(repo_dir / "vsam" / "outputs" / "vsam_02_load_matrix.csv", dtype=str)
    per_schema = lm[["target_schema", "target_table"]].drop_duplicates().groupby("target_schema").size().to_dict()
    for sch in ("bcs", "bss00098", "bss01001", "bss01104", "bss01105", "bss01108", "bss01110", "bss01112", "bss01115", "bss01116", "bss01120"):
        assert s2[f"- {sch}"] == str(per_schema.get(sch, 0)), (sch, per_schema)
    assert s2["- bss01104"] == "1" and s2["- bss01105"] == "0"
    # STEP 3: ACHFILE has a key from the pkey column (valid), BCSXREF has none
    assert (s3["files profiled"], s3["files with pk"], s3["- copybook pk (pkey column)"]) == ("2", "1", "1")
    assert (s3["PK passed files"], s3["PK failed files (key column missing in the file)"], s3["files with korg col"], s3["columns with type issues"]) == ("1", "0", "1", "0")
    # STEP 4 / 5: what was generated is what was applied (tables in every active schema + bcs); keys are only planned
    assert s4["tables generated"] == s5["tables applied"] and s4["schemas generated"] == s5["schemas applied"]
    assert int(s4["pk planned"]) >= 1 and "pk applied" not in s5
    # STEP 6: the planned keys are created on the ACHFILE copies
    assert s6["keys created"] == s4["pk planned"] and s6["keys failed (table stays keyless)"] == "0"
    # STEP 7: files and rows add up
    assert (s7["total s3 files"], s7["- loaded"], s7["- failed"]) == ("2", "2", "0")
    assert int(s7["total rows"]) == int(s7["- inserted"]) + int(s7["- updated"]) + int(s7["- rejected"]) + int(s7["- skipped"]) == 60
    assert (s7["- inserted"], s7["- rejected"]) == ("60", "0")
    assert s7["rows reconcile (read = inserted + updated + unchanged + duplicates + rejected)"] == "OK"
    # Step 6 applied the keys: Step 07 only loads data
    assert q("SELECT count(*) FROM pg_index WHERE indrelid = 'bss01104.stg_achfile_v'::regclass AND indisprimary") == "1"


BLK_COPYBOOK = """\
       01  BLK-REC.                                                     00010001
           05  BLK-KEY.                                                 00020001
               10  BLK-FUND-ID            PIC 9(6)    VALUE ZERO.       00030001
               10  BLK-KORG               PIC 9(4)    VALUE ZERO.       00040001
           05  BLK-DATA.                                                00050001
               10  BLK-NAME               PIC X(20)   VALUE SPACE.      00060001
               10  BLK-OPEN-DT            PIC 9(8)    VALUE ZERO.       00070001
"""


def test_every_mapping_table_exists_in_every_active_schema_even_without_an_s3_file(repo, monkeypatch):
    repo_dir, data, env = repo
    (repo_dir / "vsam" / "inputs" / "copybooks" / "BLKFUND.txt").write_text(BLK_COPYBOOK)     # mapped to stg_blkfund_wrk_rec_v, no S3 file
    write_snapshot(data, "20240101", "A", range(1, 6), "x", 3)
    out = run_steps_collect(repo_dir, env, STEPS[:6])
    import vsam.common_mapping as cmap
    from vsam.common_mapping import get_all_active_schemas
    monkeypatch.setattr(cmap, "MASTER_MAPPING_FILE", repo_dir / "vsam" / "inputs" / "vsam_master_mapping.xlsx")    # the copy the steps used
    schemas = sorted(set(get_all_active_schemas()))
    assert len(schemas) == 10 and "bss01106" not in schemas and "bcs" in schemas                  # the 3 inactive schemas are excluded
    for table in ("stg_achfile_v", "stg_bcsxref_rec_v", "stg_blkfund_wrk_rec_v"):
        got = q(f"SELECT string_agg(table_schema, ',' ORDER BY table_schema) FROM information_schema.tables WHERE table_name = '{table}'")
        assert got.split(",") == schemas, (table, got)
    assert q("SELECT count(*) FROM information_schema.tables WHERE table_schema IN ('bss01106', 'bss01107', 'bss01120')") == "0"
    # the copybook table has its copybook columns and its key (BLK-KEY group) in every schema
    assert q("SELECT string_agg(column_name || ':' || data_type, ',' ORDER BY ordinal_position) FROM information_schema.columns "
             "WHERE table_schema = 'bss01110' AND table_name = 'stg_blkfund_wrk_rec_v' AND column_name NOT LIKE 'created%' "
             "AND column_name NOT LIKE 'modified%'") == "blk_fund_id:character varying,blk_korg:character varying,blk_name:character varying,blk_open_dt:character varying"
    assert q("SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid JOIN pg_namespace n ON n.oid = c.relnamespace "
             "WHERE c.relname = 'stg_blkfund_wrk_rec_v' AND i.indisprimary") == "10"
    s4, s5 = summary_of(out["vsam_04_generate_ddl"]), summary_of(out["vsam_05_apply_ddl"])
    assert int(s4["tables generated"]) == int(s5["tables applied"]) >= 30 and s4["schemas generated"] == s5["schemas applied"] == "10"
    assert "no S3 file mapped" in out["vsam_04_generate_ddl"] and "stg_blkfund_wrk_rec_v" in out["vsam_04_generate_ddl"]


# ---------------------------------------------------------------------------------------------------------------------
# Step 06 apply-obj is optional: without it every table is keyless and every run truncates and reloads it
# ---------------------------------------------------------------------------------------------------------------------
KEYLESS = [n for n in STEPS if n != "vsam_06_apply_obj"]
PK_SQL = ("SELECT count(*) FROM pg_index WHERE indrelid = 'bss01104.stg_achfile_v'::regclass AND indisprimary")


def run_obj(repo_dir, env, *extra):
    return subprocess.run([sys.executable, "-m", "vsam.vsam_06_apply_obj", *extra], cwd=repo_dir, env=env, capture_output=True,
                          text=True, timeout=300)


def test_without_step_06_every_table_is_keyless_and_reloaded_on_every_run(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "first"], ["A", "104", "2.5", "1001", "2024-01-01", "same key twice"],
        ["A", "104", "3.5", "", "2024-01-01", "blank key"], ["", "", "", "", "", ""], ["0", "0", "0", "0", "0", "0"]])
    run_steps(repo_dir, env, KEYLESS[:6])
    assert q(PK_SQL) == "0"                                                                  # no key although the copybook has one
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    # keyless: duplicates and blank keys load; only the empty / all-zero records are rejected
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "3"
    assert q("SELECT string_agg(DISTINCT reason, ',') FROM sweep_ctl.load_rejects WHERE target_table = 'stg_achfile_v'") == "ALL_NULL"
    assert "truncate + reload" in r.stdout
    ach = load_summary(repo_dir)["stg_achfile_v"]
    assert ach["load strategy"] == "truncate + reload" and ach["table rows after"] == 3 and ach["rejected by reason"] == "ALL_NULL = 2"
    r = run_step6(repo_dir, env)                                                             # unchanged file: reloaded, not skipped
    assert r.returncode == 0 and "Nothing to do" not in r.stdout + r.stderr
    ach = load_summary(repo_dir)["stg_achfile_v"]
    assert (ach["table rows before"], ach["rows removed by truncate"], ach["table rows after"]) == (3, 3, 3)
    assert q(PK_SQL) == "0"


def test_step_06_keys_the_tables_and_step_07_then_upserts_and_rejects_the_rest(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "first"], ["A", "104", "2.5", "1001", "2024-01-01", "last"],
        ["A", "104", "3.5", "", "2024-01-01", "blank key"], ["A", "112", "4.5", "1002", "2024-01-01", "ok"]])
    run_steps(repo_dir, env, STEPS[:7])
    assert q(PK_SQL) == "1"
    assert q("SELECT count(*), min(extra_note) FROM bss01104.stg_achfile_v WHERE account_number = '1001'") == "1|last"
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "1" and q("SELECT count(*) FROM bss01112.stg_achfile_v") == "1"
    assert q("SELECT string_agg(reason || '=' || n, ',' ORDER BY reason) FROM (SELECT reason, count(*) n FROM sweep_ctl.load_rejects "
             "WHERE target_table = 'stg_achfile_v' GROUP BY 1) x") == "DUP_IN_FILE=1,PK_BLANK=1"
    ach = load_summary(repo_dir)["stg_achfile_v"]
    assert ach["load strategy"] == "upsert" and (ach["inserted"], ach["duplicates dropped"]) == (2, 1)
    # a changed file upserts: the table is never emptied
    f = data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv"
    write_csv(f, HDR, [["B", "104", "1.5", "1001", "2024-01-01", "x"], ["A", "104", "9.5", "1003", "2024-01-01", "new"]])
    st = f.stat()
    os.utime(f, (st.st_atime + 5, st.st_mtime + 5))
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    r = run_step6(repo_dir, env)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q("SELECT count(*) FROM bss01104.stg_achfile_v") == "2"
    assert q("SELECT status_code FROM bss01104.stg_achfile_v WHERE account_number = '1001'") == "B"


def test_apply_obj_tables_and_exclude_and_later_keys(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 4), "x", 3)
    run_steps(repo_dir, env, STEPS[:5])
    r = run_obj(repo_dir, env, "--exclude", "stg_achfile_v")
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    assert q(PK_SQL) == "0"
    s = summary_of(r.stdout)
    assert s["keys created"] == "0" and int(s["- excluded (--exclude)"]) >= 1
    r = run_obj(repo_dir, env, "--tables", "stg_achfile_v", "--schema", "bss01104", "--dry-run")
    assert r.returncode == 0 and q(PK_SQL) == "0" and summary_of(r.stdout)["keys that would be created (dry run)"] == "1"
    r = run_obj(repo_dir, env, "--tables", "stg_achfile_v", "--schema", "bss01104")
    assert r.returncode == 0 and q(PK_SQL) == "1" and summary_of(r.stdout)["keys created"] == "1"
    assert q("SELECT count(*) FROM pg_index i JOIN pg_class c ON c.oid = i.indrelid WHERE c.relname = 'stg_achfile_v' AND i.indisprimary") == "1"
    r = run_obj(repo_dir, env, "--tables", "stg_achfile_v", "--schema", "bss01104")                # idempotent
    assert r.returncode == 0 and summary_of(r.stdout)["keys already in place"] == "1"
    r = run_obj(repo_dir, env, "--tables", "no_such_table")
    assert r.returncode == 0 and "not in the key plan" in r.stdout


def test_a_key_that_the_data_cannot_take_leaves_the_table_keyless(repo):
    repo_dir, data, env = repo
    write_csv(data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv", HDR, [
        ["A", "104", "1.5", "1001", "2024-01-01", "x"], ["A", "104", "2.5", "1001", "2024-01-01", "dup"], ["A", "104", "3.5", "", "2024-01-01", "null"]])
    run_steps(repo_dir, env, KEYLESS[:6])
    r = subprocess.run([sys.executable, "-m", "vsam.vsam_07_load_data"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0 and q("SELECT count(*) FROM bss01104.stg_achfile_v") == "3"
    q("UPDATE bss01104.stg_achfile_v SET account_number = NULL WHERE extra_note = 'null'")
    r = run_obj(repo_dir, env, "--schema", "bss01104")
    assert r.returncode != 0 and q(PK_SQL) == "0"
    assert "duplicated key value" in r.stdout and "NULL key column" in r.stdout
    assert summary_of(r.stdout)["- duplicates / NULLs in the data"] == "1"


def test_a_table_with_a_key_fails_a_file_that_lacks_the_key_column_and_validate_audits_keys(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 4), "x", 3)
    run_steps(repo_dir, env, STEPS[:7])
    r = subprocess.run([sys.executable, "-m", "vsam.vsam_08_validate"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stdout[-1500:]
    assert summary_of(r.stdout)["PK issues (key differs from the planned one)"] == "0" and int(summary_of(r.stdout)["tables with a pk in the database"]) >= 1
    f = data / "FDICSWP_FDIC_ACHFILE_FLAT_20240101.csv"
    write_csv(f, ["status_code", "b_korg", "amount", "effective_date", "extra_note"], [["A", "104", "1.5", "2024-01-01", "x"]])
    st = f.stat()
    os.utime(f, (st.st_atime + 5, st.st_mtime + 5))
    run_steps(repo_dir, env, ["vsam_02_inventory"])
    r = run_step6(repo_dir, env)
    assert r.returncode != 0 and q("SELECT count(*) FROM bss01104.stg_achfile_v") == "2"        # file failed, table untouched

def test_validate_reports_a_planned_key_that_was_not_applied_as_keyless_by_choice(repo):
    repo_dir, data, env = repo
    write_snapshot(data, "20240101", "A", range(1, 4), "x", 3)
    run_steps(repo_dir, env, KEYLESS[:6])
    r = subprocess.run([sys.executable, "-m", "vsam.vsam_08_validate"], cwd=repo_dir, env=env, capture_output=True, text=True, timeout=300)
    assert r.returncode == 0, r.stdout[-1500:] + r.stderr[-1500:]
    s = summary_of(r.stdout)
    assert s["tables with a pk in the database"] == "0" and int(s["- key planned but not applied (keyless, by choice)"]) >= 1


def test_force_pk_env_is_rejected(repo):
    repo_dir, data, env = repo
    r = run_obj(repo_dir, dict(env, VSAM_FORCE_PK="1"))
    assert r.returncode != 0 and "removed" in r.stdout + r.stderr
