#!/usr/bin/env python3
"""
vsam/common_copybook.py - COBOL copybook parsing, SQL type derivation and column-profile merging.
"""
import re
from datetime import datetime
import pandas as pd
from sweep_common import norm_col
from vsam.common_cobol import read_copybook_tree
from vsam.common_config import FN


def norm_usage(u):
    """COMPUTATIONAL-3 / PACKED-DECIMAL -> COMP-3, COMPUTATIONAL / BINARY -> COMP."""
    u = (u or "").upper().replace("COMPUTATIONAL", "COMP")
    return {"BINARY": "COMP", "PACKED-DECIMAL": "COMP-3"}.get(u, u)


def dedupe(names):
    seen, out = {}, []
    for n in names:
        if n in seen:
            seen[n] += 1
            out.append(f"{n}_{seen[n]}")
        else:
            seen[n] = 0
            out.append(n)
    return out


def parse_filename(name):
    """
    FDICSWP_<COMPANY>_<SOURCE>_FLAT[_<timestamp>].csv[.gz] -> (company_token, source, date | datetime | None)
    The timestamp is interpreted by `extract_version_key` (MMDDYYYY, YYYYMMDD, YYMMDD, YYYYMMDDHHMMSS ...).
    """
    m = FN.match(name)
    if not m:
        return None
    co, src, stamp = m.groups()
    from vsam.common_files import extract_version_key      # imported lazily: common_files imports this module
    digits = re.sub(r"\D", "", stamp or "")
    key = re.sub(r"\D", "", extract_version_key(digits)) if digits else ""
    dt = None
    try:
        if len(key) >= 14:
            dt = datetime.strptime(key[:14], "%Y%m%d%H%M%S")
        elif len(key) == 8:
            dt = datetime.strptime(key, "%Y%m%d").date()
        elif len(key) == 6:
            dt = datetime.strptime(key, "%y%m%d").date()
    except ValueError:
        dt = None
    return co.upper(), src.upper(), dt


def columns_from_headers(df: pd.DataFrame) -> list:
    """
    Column metadata for a file WITHOUT a copybook: one text column per file header. Nothing is inferred from the data
    (types come from copybooks); no value is converted.
    """
    out = []
    if df is None:
        return out
    for col_name in df.columns:
        out.append({"col_name": norm_col(col_name), "header": str(col_name), "sql_type": "text", "is_filler": "NO"})
    return out


# -----------------------------------------------------------------------------
# Copybook Parser
# -----------------------------------------------------------------------------
def sql_type(pic, usage):
    """
    Standard COBOL -> PostgreSQL mapping:
      PIC X(n) / A(n)                         varchar(n)  (Step 03 widens it to the longest value found)
      integer fields without V that are COMP-3 or DISPLAY, signed or not (S9(7) COMP-3, S9(5), 9(7))
                                              varchar(n)  (text: leading zeros kept, dates / odd values load as they are; Step 03 widens it)
      PIC S9(p)V9(s) COMP-3 and zoned DISPLAY with decimals  numeric(p+s, s)   (never float / real)
      COMP / COMP-4 / COMP-5 / BINARY         S9(1-4) smallint, S9(5-9) integer, S9(10-18) bigint
                                              (an unsigned 9-digit one is bigint: it can exceed 2,147,483,647)
      COMP-1 real, COMP-2 double precision
    """
    u = norm_usage(usage)
    if u == "COMP-1":
        return "real"
    if u == "COMP-2":
        return "double precision"
    p = re.sub(r"([A-Za-z9])\((\d+)\)", lambda m: m.group(1) * int(m.group(2)), (pic or "").upper())
    if p and set(p) <= set("S9V"):
        ip, _, dp = p.replace("S", "").partition("V")
        ints, scale = len(ip), len(dp)
        tot = ints + scale
        if tot == 0:
            return "text"
        if scale == 0 and u not in ("COMP", "COMP-4", "COMP-5"):
            return f"varchar({tot})"                                    # integer COMP-3 / DISPLAY (signed or not): kept as text
        if u in ("COMP", "COMP-4", "COMP-5") and scale == 0:           # binary integer
            if tot <= 4:
                return "smallint"
            if tot <= 8 or (tot == 9 and "S" in p):
                return "integer"
            return "bigint" if tot <= 18 else f"numeric({tot},0)"
        return f"numeric({tot},{scale})"                                # packed (COMP-3), zoned DISPLAY, binary with decimals
    if p and set(p) <= set("XA9") and ("X" in p or "A" in p):
        return f"varchar({len(p)})"
    return "text"


def field_lengths(pic, usage):
    u = norm_usage(usage)
    if u == "COMP-1":
        return 4, 4
    if u == "COMP-2":
        return 8, 8
    p = re.sub(r"([A-Za-z9])\((\d+)\)", lambda m: m.group(1) * int(m.group(2)), (pic or "").upper())
    if "X" in p or "A" in p:
        return len(p), len(p)
    digits = p.count("9")
    if u in ("COMP", "COMP-4", "COMP-5"):
        return digits, 2 if digits <= 4 else 4 if digits <= 9 else 8
    if u == "COMP-3":
        return digits, digits // 2 + 1
    return digits, digits


def parse_copybook(path):
    root = read_copybook_tree(path)
    stack = [root]
    while stack:                      # normalise raw usage / defaults on every node
        node = stack.pop()
        stack.extend(node["children"])
        node["usage"] = norm_usage(node["usage_raw"]) if node.get("usage_raw") else None

    def flat(nodes, sfx=""):
        for n in nodes:
            if n["redef"]:
                continue
            for i in range(1, (n["occurs"] or 1) + 1):
                s2 = sfx + (f"_{i}" if n["occurs"] else "")
                if n["children"]:
                    yield from flat(n["children"], s2)
                elif n["pic"] or n["usage"] in ("COMP-1", "COMP-2"):
                    ld, ls = field_lengths(n["pic"], n["usage"])
                    yield {
                        "name": n["name"] + s2, "pic": n["pic"], "usage": n["usage"],
                        "filler": n["name"].upper() == "FILLER", "len_display": ld, "len_storage": ls,
                        "sql_type": sql_type(n["pic"], n["usage"])
                    }
    return list(flat(root["children"]))


def copybook_types(fields):
    names = dedupe([norm_col(f["name"]) for f in fields])
    return dict(zip(names, [f["sql_type"] for f in fields]))


# -----------------------------------------------------------------------------
# Target Profiles Merger for Multi-Company Shared Tables
# -----------------------------------------------------------------------------
_INT_TYPES = ["smallint", "integer", "bigint"]


def _num_info(t):
    t = t.lower()
    if t in ("smallint", "integer", "bigint"):
        return {"smallint": (5, 0), "integer": (10, 0), "bigint": (19, 0)}[t]
    m = re.fullmatch(r"numeric\((\d+),(\d+)\)", t)
    return (int(m.group(1)), int(m.group(2))) if m else ("any", 0) if t == "numeric" else None


def merge_type(a, b):
    if a == b:
        return a
    ta, tb = a.lower(), b.lower()
    va, vb = re.fullmatch(r"varchar\((\d+)\)", ta), re.fullmatch(r"varchar\((\d+)\)", tb)
    if va and vb:
        return f"varchar({max(int(va.group(1)), int(vb.group(1)))})"
    ca, cb = re.fullmatch(r"(?:var)?char\((\d+)\)", ta), re.fullmatch(r"(?:var)?char\((\d+)\)", tb)
    if ca and cb:
        return f"varchar({max(int(ca.group(1)), int(cb.group(1)))})"
    na, nb = _num_info(ta), _num_info(tb)
    if na and nb:
        if na[0] == "any" or nb[0] == "any":
            return "numeric"
        if ta in _INT_TYPES and tb in _INT_TYPES:                        # both binary integers: the wider one
            return max(ta, tb, key=_INT_TYPES.index)
        scale = max(na[1], nb[1])
        ints = max(na[0] - na[1], nb[0] - nb[1])
        return f"numeric({ints + scale},{scale})"
    if {ta, tb} <= {"date", "timestamp"}:
        return "timestamp"
    return "text"


def merge_profiles(plist):
    import copy
    base = copy.deepcopy(plist[0])
    byname = {c["name"]: c for c in base["columns"]}
    for p in plist[1:]:
        for c in p["columns"]:
            if c["name"] in byname:
                byname[c["name"]]["sql_type"] = merge_type(byname[c["name"]]["sql_type"], c["sql_type"])
            else:
                nc = copy.deepcopy(c)
                base["columns"].append(nc)
                byname[nc["name"]] = nc
    keys = [list(p.get("key") or []) for p in plist]
    common = [k for k in keys[0] if all(k in kk for kk in keys)]
    if all(kk == keys[0] for kk in keys):
        base["key"] = keys[0]
    else:
        base["key"] = common
        base["key_source"] = "SHARED_COMMON_COLUMNS" if common else "NONE"
    base["shared_by"] = sorted({f"{p.get('company')}|{p.get('source_file')}" for p in plist})
    base["issues"] = list(base.get("issues", [])) + [
        f"SHARED_TABLE_MULTI_COMPANY:{len(base['shared_by'])} sources, key {base['key']} verified per company only"
    ]
    return base


def target_profiles(lm, prof):
    out = {}
    for (s, t), g in lm.groupby(["target_schema", "target_table"]):
        ps = []
        for co, src in dict.fromkeys(zip(g["source_company"], g["source_file"])):
            p = prof.get(f"{co}|{src}")
            if p and p.get("status") == "OK":
                ps.append(p)
        if ps:
            out[(s, t)] = ps[0] if len(ps) == 1 else merge_profiles(ps)
    return out
