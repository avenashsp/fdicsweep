#!/usr/bin/env python3
"""
vsam/common_dates.py - Date columns of VSAM files: which columns are dates, which format they use, and how a value
becomes a `timestamp without time zone`.

A column is a DATE column when its name has a word-boundary token DATE or DT (_DATE, DATE_, _DT, DT_ - e.g.
AUDIT_DT, ACCT_DATE_OPEN, TRANS_DATE; never DATETIME or UPDATED). The copybook field name counts as well as the
table column name.

Formats (one format per column, found from ALL values; the first that fits every usable value wins, in this order):
    CYYMMDD   C=0 -> 19YY, C=1 -> 20YY          YYYYDDD   year + day of year
    YYYYMMDD  YYMMDD  00-49 -> 20YY, 50-99 -> 19YY
    YYYY_MM_DD   YYYY-MM-DD   YYYY/MM/DD   MM/DD/YYYY   ISO_TS (YYYY-MM-DD HH:MM:SS[.ffffff], also with a T)
Sentinel values (all 0s or all 9s once separators are removed: 000000, 9999999, 0000-00-00, 99/99/9999 ...) load as
NULL. If any other value is not a valid date in the chosen format, the column is NOT converted: it keeps its standard
copybook type (and the loader would reject such values as BAD_VALUE).

The same rules exist twice: here (Python, used by Step 03 to decide the column type) and as SQL functions in
vsam/vsam_06_pipeline.py (used by Step 06 to convert); tests keep them in step.
"""
import re

import pandas as pd

DATE_FORMATS = ("CYYMMDD", "YYYYDDD", "YYYYMMDD", "YYMMDD", "YYYY_MM_DD", "YYYY-MM-DD", "YYYY/MM/DD", "MM/DD/YYYY", "ISO_TS")
TIMESTAMP_TYPE = "timestamp"          # PostgreSQL: timestamp without time zone

# Regex of the SHAPE of each format (validity of the calendar date is checked separately)
SHAPE = {
    "CYYMMDD": r"[01]\d{6}",
    "YYYYDDD": r"\d{7}",
    "YYYYMMDD": r"\d{8}",
    "YYMMDD": r"\d{6}",
    "YYYY_MM_DD": r"\d{4}_\d{2}_\d{2}",
    "YYYY-MM-DD": r"\d{4}-\d{2}-\d{2}",
    "YYYY/MM/DD": r"\d{4}/\d{2}/\d{2}",
    "MM/DD/YYYY": r"\d{2}/\d{2}/\d{4}",
    "ISO_TS": r"\d{4}-\d{2}-\d{2}[ T]\d{2}:\d{2}:\d{2}(\.\d{1,6})?",
}


def is_date_name(*names):
    """True when any of the names has a DATE or DT token (split on _ and -)."""
    for n in names:
        if n and any(t in ("DATE", "DT") for t in re.split(r"[_\-\s]+", str(n).upper())):
            return True
    return False


def is_sentinel(value):
    """All 0s or all 9s once every non-digit is removed (and at least one digit)."""
    digits = re.sub(r"\D", "", str(value))
    return bool(digits) and (set(digits) == {"0"} or set(digits) == {"9"})


def _iso(fmt, s):
    """'YYYY-MM-DD[ HH:MM:SS]' text for a value of this shape, or None when the shape does not fit."""
    if not re.fullmatch(SHAPE[fmt], s):
        return None
    if fmt == "CYYMMDD":
        return f"{1900 + 100 * int(s[0]) + int(s[1:3]):04d}-{s[3:5]}-{s[5:7]}"
    if fmt == "YYYYDDD":
        y, doy = int(s[:4]), int(s[4:])
        if y < 1000 or not 1 <= doy <= 366:
            return None
        d = pd.Timestamp(year=y, month=1, day=1) + pd.Timedelta(days=doy - 1)
        return d.strftime("%Y-%m-%d") if d.year == y else None
    if fmt == "YYYYMMDD":
        return f"{s[:4]}-{s[4:6]}-{s[6:8]}"
    if fmt == "YYMMDD":
        yy = int(s[:2])
        return f"{2000 + yy if yy < 50 else 1900 + yy:04d}-{s[2:4]}-{s[4:6]}"
    if fmt in ("YYYY_MM_DD", "YYYY/MM/DD"):
        return s.replace("_", "-").replace("/", "-")
    if fmt == "YYYY-MM-DD":
        return s
    if fmt == "MM/DD/YYYY":
        return f"{s[6:10]}-{s[0:2]}-{s[3:5]}"
    return s.replace("T", " ")                         # ISO_TS


def parse_value(fmt, value):
    """pandas Timestamp, or None when the value is not a valid date in this format (sentinels are the caller's job)."""
    iso = _iso(fmt, str(value).strip())
    if iso is None:
        return None
    try:
        return pd.Timestamp(iso)
    except (ValueError, OverflowError):
        return None


def usable_values(series):
    """Non-empty, non-sentinel, stripped string values of a column."""
    s = series.dropna().astype(str).str.strip()
    s = s[s != ""]
    if s.empty:
        return s
    digits = s.str.replace(r"\D", "", regex=True)
    sentinel = (digits != "") & (digits.str.fullmatch(r"0+") | digits.str.fullmatch(r"9+"))
    return s[~sentinel]


def detect_format(series):
    """
    (format or None, usable value count, count of values that are not valid in the closest format). The format
    must fit EVERY usable value; None when there is nothing to check or no single format fits.
    """
    s = usable_values(series)
    if s.empty:
        return None, 0, 0
    counts = s.value_counts()                       # distinct strings are few compared with the rows
    best_ok = 0
    for fmt in DATE_FORMATS:
        ok = sum(n for v, n in counts.items() if parse_value(fmt, v) is not None)
        if ok == len(s):
            return fmt, len(s), 0
        best_ok = max(best_ok, ok)
    return None, len(s), len(s) - best_ok
