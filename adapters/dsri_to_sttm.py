"""Adapter: convert a Hive ETL job-config JSON (e.g. ``DSRI_FNL.json``) into
the STTMSpec shape expected by ``json_sttm_generator``.

The DSRI-style job config encodes the target as a SQL string in
``inputConfigurations[*].targetQuery`` and the physical sources in
``inputConfigurations[*].sourceTables`` (a list of comma-joined fully-
qualified table names). This adapter parses those out and emits one STTM
dataframe per ``inputConfigurations`` entry.

Usage:
    python adapters/dsri_to_sttm.py <input.json> [-o output.xlsx]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import List, Optional, Tuple

# Allow running as a top-level script from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from json_sttm_generator import (  # noqa: E402
    ColumnSpec,
    DataframeSpec,
    STTMSpec,
    write_workbook,
)


_SELECT_LIST_RE = re.compile(
    r"select\s+(?P<cols>.+?)\s+from\s+",
    re.IGNORECASE | re.DOTALL,
)


def _split_top_level(select_list: str) -> List[str]:
    """Split a SELECT list by commas at parenthesis depth 0."""
    parts: List[str] = []
    depth = 0
    buf: List[str] = []
    for ch in select_list:
        if ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == "," and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _split_expr_alias(item: str) -> Tuple[str, str]:
    """Return ``(expression, alias)`` for one SELECT-list item.

    Recognises ``expr AS alias`` and the implicit ``expr alias`` form, while
    leaving parenthesised expressions intact.
    """
    text = item.strip()
    m = re.search(r"\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", text, re.IGNORECASE)
    if m:
        return text[: m.start()].strip(), m.group(1)
    m = re.search(r"\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", text)
    if m and "(" not in text[m.start():]:
        return text[: m.start()].strip(), m.group(1)
    return text, text


def _final_select(query: str) -> Optional[str]:
    """Return the outermost (last) ``select ... from ...`` projection."""
    matches = list(_SELECT_LIST_RE.finditer(query))
    if not matches:
        return None
    return matches[-1].group("cols")


def _collect_source_tables(cfg: dict) -> List[str]:
    raw = cfg.get("sourceTables") or []
    tables: List[str] = []
    for entry in raw:
        if not isinstance(entry, str):
            continue
        for t in entry.split(","):
            t = t.strip()
            if t:
                tables.append(t)
    return tables


def _columns_from_query(query: str) -> List[ColumnSpec]:
    cols_text = _final_select(query)
    if not cols_text:
        return []
    columns: List[ColumnSpec] = []
    for item in _split_top_level(cols_text):
        expr, alias = _split_expr_alias(item)
        is_derived = expr.lower() != alias.lower()
        columns.append(
            ColumnSpec(
                name=expr,
                type="string",
                nullable=True,
                target_name=alias.upper(),
                target_type="VARCHAR(4000)",
                transformation="DERIVED" if is_derived else "DIRECT",
                notes="Inferred from targetQuery final SELECT",
            )
        )
    return columns


def adapt(payload: dict) -> STTMSpec:
    """Convert a DSRI-style job config dict into an STTMSpec."""
    if not isinstance(payload, dict):
        raise ValueError("Top-level JSON must be an object.")
    configs = payload.get("inputConfigurations") or []
    if not isinstance(configs, list) or not configs:
        raise ValueError("Missing/empty 'inputConfigurations' list.")

    app = str(payload.get("app") or "")
    zone = str(payload.get("zone") or "")
    source_system = " / ".join(x for x in (app, zone) if x) or "DSRI"

    spec = STTMSpec(source_system=source_system, target_system="HIVE")
    for idx, cfg in enumerate(configs):
        if not isinstance(cfg, dict):
            continue
        target_table = str(cfg.get("hiveTargetTableName") or f"target_{idx}")
        df_name = "; ".join(_collect_source_tables(cfg)) or f"sources_{idx}"
        query = str(cfg.get("targetQuery") or "")
        cols = _columns_from_query(query)
        if not cols:
            cols = [ColumnSpec(
                name="<unknown>", type="string",
                target_name="UNKNOWN", target_type="VARCHAR(4000)",
                transformation="DERIVED",
                notes="targetQuery missing or unparseable",
            )]
        spec.dataframes.append(DataframeSpec(
            name=df_name,
            target_table=target_table,
            description=str(cfg.get("loadType") or ""),
            columns=cols,
        ))
    return spec


def adapt_from_path(path: Path) -> STTMSpec:
    with path.open("r", encoding="utf-8") as f:
        return adapt(json.load(f))


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("input", help="Path to DSRI-style JSON config")
    p.add_argument(
        "-o", "--output",
        default=None,
        help="Output xlsx path (default: <input-stem>_STTM.xlsx beside input)",
    )
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    in_path = Path(args.input)
    if not in_path.is_file():
        print(f"ERROR: input file not found: {in_path}", file=sys.stderr)
        return 2
    out_path = Path(args.output) if args.output else in_path.with_name(
        f"{in_path.stem}_STTM.xlsx"
    )
    try:
        spec = adapt_from_path(in_path)
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"ERROR: invalid input JSON: {exc}", file=sys.stderr)
        return 3
    written = write_workbook(spec, out_path)
    total_cols = sum(len(df.columns) for df in spec.dataframes)
    print(
        f"Wrote STTM workbook: {written} "
        f"({len(spec.dataframes)} dataframe(s), {total_cols} column(s))"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
