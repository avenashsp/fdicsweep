"""Pure unit tests of the --fast-bulk rule (no database): only a BARE table qualifies."""
import copy

from oracle.oracle_06_pipeline import fast_bulk_blockers

COLS = {
    "id": {"type": "bigint", "notnull": True, "hasdef": True, "identity": "d", "generated": ""},
    "v": {"type": "text", "notnull": True, "hasdef": False, "identity": "", "generated": ""},
    "s": {"type": "integer", "notnull": True, "hasdef": True, "identity": "", "generated": ""},      # serial default
}
BARE = {"table": "t", "columns": COLS, "keys": [], "checks": [], "fks": [], "triggers": [], "indexes": [], "all_triggers": []}


def meta(**over):
    m = copy.deepcopy(BARE)
    m.update(over)
    return m


def idx(name, table="t", **kw):
    return dict({"name": name, "table": table, "primary": False, "unique": False, "valid": True, "partial": False,
                 "expr": False, "constraint": False}, **kw)


def test_bare_table_with_not_null_identity_by_default_and_serial_qualifies():
    assert fast_bulk_blockers(meta(), ["id", "v", "s"]) == []


def test_every_blocker_alone_is_reported_with_the_object_name():
    cases = {
        "primary key pk_t": meta(indexes=[idx("pk_t", primary=True, unique=True, constraint=True)]),
        "unique constraint uq_t": meta(indexes=[idx("uq_t", unique=True, constraint=True)]),
        "unique index ux": meta(indexes=[idx("ux", unique=True)]),
        "index idx_x": meta(indexes=[idx("idx_x")]),
        "index idx_p (partial)": meta(indexes=[idx("idx_p", partial=True)]),
        "index idx_e (expression)": meta(indexes=[idx("idx_e", expr=True)]),
        "index idx_i (invalid)": meta(indexes=[idx("idx_i", valid=False)]),
        "index idx_child on t_2024": meta(indexes=[idx("idx_child", table="t_2024")]),
        "CHECK constraint ck_t": meta(checks=[{"name": "ck_t", "expr": "id > 0", "cols": ["id"]}]),
        "foreign key fk_t": meta(fks=[{"name": "fk_t", "parent": "p", "self_ref": False, "cols": ["id"], "parent_cols": ["id"]}]),
        "trigger trg_t": meta(all_triggers=[{"name": "trg_t", "table": "t", "enabled": True}]),
        "trigger trg_d (disabled)": meta(all_triggers=[{"name": "trg_d", "table": "t", "enabled": False}]),
    }
    for expect, m in cases.items():
        why = fast_bulk_blockers(m, ["id", "v"])
        assert len(why) == 1 and expect in why[0], (expect, why)


def test_generated_always_identity_in_the_file_blocks_only_when_the_file_carries_it():
    m = meta()
    m["columns"] = dict(COLS, id=dict(COLS["id"], identity="a"))
    assert "GENERATED ALWAYS identity column id" in fast_bulk_blockers(m, ["id", "v"])[0]
    assert fast_bulk_blockers(m, ["v"]) == []


def test_a_table_that_already_holds_rows_is_not_a_reason():
    import inspect
    assert list(inspect.signature(fast_bulk_blockers).parameters) == ["meta", "header_cols"]
    assert not any("empty" in w for w in fast_bulk_blockers(meta(indexes=[idx("i")]), ["id"]))
