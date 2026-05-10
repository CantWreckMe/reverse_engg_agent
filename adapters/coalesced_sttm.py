"""Coalesce a multi-stage ETL pipeline into a single source -> final-target
STTM workbook.

Inputs are pairs of (job-config JSON, ``.properties`` file). A *staging*
stage's ``hiveTargetTableName`` is treated as an intermediate table; its
columns are NOT emitted as STTM rows. Instead, every column in the *final*
stage that reads from the staging table is rewritten so its Source Object
points at the original raw source tables and the Transformation Logic
column captures the full, composed expression chain (final wrapper applied
on top of the staging expression).

The staging stage's ``targetQuery`` is parsed CTE-aware:
- Common Table Expressions defined with ``WITH name AS ( SELECT ... )`` are
  registered.
- For each output alias of the outermost SELECT we walk through CTEs (when
  the alias is a bare column ref pointing into another CTE) until we hit a
  real table or a non-trivial expression. The composed expression and the
  raw FROM tables encountered are captured.

The final stage's columns are then resolved against that map. Pure
constants / parameters / `current_timestamp` are emitted as ``CONSTANT``
rows with no source field.

Usage:
    python adapters/coalesced_sttm.py \
        --staging DSRI_FNL.json,DSRI_FNL.properties \
        --final   DSRI.json,DSRI.properties \
        [--env dev] [-o DSRI_Coalesced_STTM.xlsx]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from collections import OrderedDict
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple

# Allow running from repo root.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from adapters.etl_job_to_sttm import (  # noqa: E402
    parse_properties,
    substitute_in_obj,
)

try:
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "openpyxl is required. Install with: pip install openpyxl"
    ) from exc


# ---------------------------------------------------------------------------
# SQL lexing helpers
# ---------------------------------------------------------------------------


def _normalize_ws(text: str) -> str:
    return re.sub(r"\s+", " ", text).strip()


def _split_top_level(text: str, sep: str = ",") -> List[str]:
    parts: List[str] = []
    depth = 0
    in_sq = False
    buf: List[str] = []
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == "'" and (i == 0 or text[i - 1] != "\\"):
            in_sq = not in_sq
            buf.append(ch)
        elif in_sq:
            buf.append(ch)
        elif ch == "(":
            depth += 1
            buf.append(ch)
        elif ch == ")":
            depth = max(0, depth - 1)
            buf.append(ch)
        elif ch == sep and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
        else:
            buf.append(ch)
        i += 1
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def _find_keyword(text: str, keyword: str, start: int = 0) -> int:
    """Find a SQL keyword at depth 0, outside string literals. Returns -1."""
    depth = 0
    in_sq = False
    pattern = re.compile(rf"\b{re.escape(keyword)}\b", re.IGNORECASE)
    i = start
    while i < len(text):
        ch = text[i]
        if ch == "'" and (i == 0 or text[i - 1] != "\\"):
            in_sq = not in_sq
        elif in_sq:
            pass
        elif ch == "(":
            depth += 1
        elif ch == ")":
            depth = max(0, depth - 1)
        elif depth == 0:
            m = pattern.match(text, i)
            if m:
                return i
        i += 1
    return -1


def _split_expr_alias(item: str) -> Tuple[str, str]:
    text = item.strip()
    m = re.search(r"\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", text, re.IGNORECASE)
    if m:
        return text[: m.start()].strip(), m.group(1)
    m = re.search(r"\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", text)
    if m and "(" not in text[m.start():]:
        return text[: m.start()].strip(), m.group(1)
    return text, text


def is_simple_col_ref(expr: str) -> bool:
    """True when ``expr`` is a single column reference (optionally qualified)."""
    return bool(re.fullmatch(
        r"\s*(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)?[A-Za-z_][A-Za-z0-9_]*\s*",
        expr,
    ))


def simple_col_name(expr: str) -> str:
    m = re.fullmatch(
        r"\s*(?:[A-Za-z_][A-Za-z0-9_]*\s*\.\s*)?([A-Za-z_][A-Za-z0-9_]*)\s*",
        expr,
    )
    return m.group(1) if m else expr.strip()


# ---------------------------------------------------------------------------
# CTE / SELECT parsing
# ---------------------------------------------------------------------------


@dataclass
class SelectBody:
    columns: List[Tuple[str, str]] = field(default_factory=list)  # (expr, alias)
    from_text: str = ""


def parse_ctes(query: str) -> Tuple["OrderedDict[str, str]", str]:
    """Split ``WITH name AS (...) [, name2 AS (...)]* SELECT ...``.

    Returns ``(ctes, body_after_with)``. If no ``WITH`` clause is present,
    returns ``({}, query)``.

    Uses boundary regexes (``), name as (`` and ``) select``) instead of
    strict paren balancing so it tolerates malformed SQL with stray
    parentheses inside CTE bodies (common in hand-written ETL configs).
    """
    s = query.lstrip()
    if not re.match(r"with\s+", s, re.IGNORECASE):
        return OrderedDict(), s
    s = s[4:].lstrip()  # strip 'with'
    ctes: "OrderedDict[str, str]" = OrderedDict()

    cte_start_re = re.compile(r"^\s*([A-Za-z_]\w*)\s+as\s*\(", re.IGNORECASE)
    next_cte_re = re.compile(r"\)\s*,\s*([A-Za-z_]\w*)\s+as\s*\(", re.IGNORECASE)
    final_select_re = re.compile(r"\)\s*select\s", re.IGNORECASE)

    while True:
        m = cte_start_re.match(s)
        if not m:
            break
        name = m.group(1)
        body_start = m.end()  # right after the opening '('
        # Find next boundary: either ", next_cte as (" OR ") select"
        rest = s[body_start:]
        next_m = next_cte_re.search(rest)
        final_m = final_select_re.search(rest)
        if next_m and (not final_m or next_m.start() < final_m.start()):
            body = rest[: next_m.start()]
            ctes[name] = body
            # advance to start of next CTE definition
            s = rest[next_m.start() + 1 :].lstrip()  # skip the ')'
            # consume the leading ', '
            s = re.sub(r"^,\s*", "", s)
            continue
        if final_m:
            body = rest[: final_m.start()]
            ctes[name] = body
            s = rest[final_m.start() + 1 :].lstrip()  # skip the ')'
            break
        # No boundary found — take the rest as body and exit.
        ctes[name] = rest
        s = ""
        break
    return ctes, s


def parse_select(body: str) -> SelectBody:
    """Parse the outermost SELECT in ``body`` into columns + from text."""
    s = body.strip()
    sel_m = re.search(r"\bselect\b", s, re.IGNORECASE)
    if not sel_m:
        return SelectBody()
    after_select = s[sel_m.end():]
    # Find the matching FROM at depth 0
    from_idx = _find_keyword(after_select, "from")
    if from_idx == -1:
        cols_text = after_select
        from_text = ""
    else:
        cols_text = after_select[:from_idx]
        from_text = after_select[from_idx + 4:]

    # Trim trailing clauses from FROM text (where, group by, ...)
    if from_text:
        for kw in ("where", "group by", "order by", "having", "qualify"):
            kw_idx = _find_keyword(from_text, kw)
            if kw_idx != -1:
                from_text = from_text[:kw_idx]
                break

    columns: List[Tuple[str, str]] = []
    for item in _split_top_level(cols_text):
        expr, alias = _split_expr_alias(item)
        columns.append((expr.strip(), alias.strip()))
    return SelectBody(columns=columns, from_text=_normalize_ws(from_text))


_TABLE_RE = re.compile(
    r"\b((?:[A-Za-z_][A-Za-z0-9_$%\.]*))\b",
)


def extract_tables(from_text: str, cte_names: set) -> List[str]:
    """Return identifiers in ``from_text`` that look like real tables.

    Excludes CTE names. Descends into parenthesised subqueries (e.g. UNION
    bodies) so that tables inside them are still reported. Tables are
    recognised as tokens that contain a ``.`` or ``%`` (qualified or
    placeholder-qualified names).
    """
    NOISE = {
        "from", "join", "left", "right", "inner", "outer", "cross",
        "on", "and", "or", "as", "using", "lateral", "full",
        "select", "where", "group", "by", "order", "having",
        "union", "intersect", "except", "all", "distinct",
    }
    seen: set = set()
    tables: List[str] = []

    def add_token(t: str) -> None:
        t = t.strip().rstrip(",")
        if not t or t.lower() in NOISE:
            return
        if ("." in t or "%" in t) and t not in seen:
            seen.add(t)
            tables.append(t)

    def walk(text: str) -> None:
        # Scan tokens at the current paren depth; separately recurse into
        # each top-level paren group.
        depth = 0
        buf: List[str] = []
        sub_start = -1

        def flush_buf() -> None:
            if not buf:
                return
            for token in re.split(r"[\s,]+", "".join(buf)):
                add_token(token)
            buf.clear()

        for i, ch in enumerate(text):
            if ch == "(":
                if depth == 0:
                    flush_buf()
                    sub_start = i + 1
                depth += 1
            elif ch == ")":
                depth -= 1
                if depth == 0 and sub_start != -1:
                    walk(text[sub_start:i])
                    sub_start = -1
            else:
                if depth == 0:
                    buf.append(ch)
        flush_buf()

    walk(from_text)
    return tables


# ---------------------------------------------------------------------------
# Lineage resolution
# ---------------------------------------------------------------------------


@dataclass
class Lineage:
    source_field: str              # original column name (best-effort)
    source_tables: List[str]        # raw tables (no CTEs)
    transform_chain: List[str]      # outer->inner expression chain
    is_constant: bool = False       # True for literals/parameters

    def transform_text(self) -> str:
        """Render the transformation chain compactly."""
        chain = [_normalize_ws(t) for t in self.transform_chain if t]
        # Deduplicate trivial passthrough alias-renames
        deduped: List[str] = []
        for t in chain:
            if not deduped or t != deduped[-1]:
                deduped.append(t)
        return " | ".join(deduped)


_CONSTANT_RE = re.compile(
    r"^\s*("
    r"'[^']*'"                            # string literal
    r"|-?\d+(?:\.\d+)?"                  # numeric literal
    r"|null|current_timestamp|current_date|current_time"
    r"|\$\{[A-Za-z_][A-Za-z0-9_]*\}"     # ${VAR}
    r"|%[A-Za-z_][A-Za-z0-9_]*%"         # %VAR%
    r")\s*$",
    re.IGNORECASE,
)


def _is_constant_expr(expr: str) -> bool:
    return bool(_CONSTANT_RE.match(expr))


def resolve_alias_in_select(
    alias_or_col: str,
    select: SelectBody,
    ctes: "OrderedDict[str, str]",
    visited: Optional[set] = None,
    depth: int = 0,
) -> Lineage:
    """Resolve an alias / column reference through the SELECT and any CTEs.

    Walks back through CTE references when the expression is a bare column
    ref pointing at another CTE; otherwise stops and returns the expression
    as-is plus the raw tables found in the FROM clause.
    """
    visited = visited or set()
    if depth > 16:
        return Lineage(alias_or_col, [], [], False)

    # Look for the alias in this SELECT (case-insensitive). Falls back to a
    # match on the expression (for CTE chains where the inner CTE's column is
    # selected without an explicit alias).
    target = alias_or_col.lower()
    expr_match: Optional[Tuple[str, str]] = None
    for expr, alias in select.columns:
        if (alias or "").lower() == target:
            expr_match = (expr, alias)
            break
    if expr_match is None:
        for expr, alias in select.columns:
            if simple_col_name(expr).lower() == target:
                expr_match = (expr, alias)
                break

    if expr_match is None:
        # Not selected here — surface as bare column with the FROM tables.
        tables = extract_tables(select.from_text, set(ctes.keys()))
        return Lineage(alias_or_col, tables, [], False)

    expr, alias = expr_match
    chain: List[str] = []
    if alias and alias.lower() != simple_col_name(expr).lower():
        chain.append(f"{alias} = {expr}")
    elif not is_simple_col_ref(expr):
        chain.append(expr)

    if _is_constant_expr(expr):
        return Lineage(
            source_field="",
            source_tables=[],
            transform_chain=[expr.strip()] if expr.strip() else [],
            is_constant=True,
        )

    if is_simple_col_ref(expr):
        col = simple_col_name(expr)
        # Identify the FROM target: if it's a CTE, recurse into it.
        cte_name = _from_target_cte(select.from_text, ctes)
        if cte_name and (cte_name, col.lower()) not in visited:
            visited.add((cte_name, col.lower()))
            inner_select = parse_select(ctes[cte_name])
            inner = resolve_alias_in_select(
                col, inner_select, ctes, visited, depth + 1,
            )
            inner.transform_chain = chain + inner.transform_chain
            return inner
        # Otherwise the FROM is a real table (or unknown subquery alias) —
        # surface raw tables.
        tables = extract_tables(select.from_text, set(ctes.keys()))
        return Lineage(col, tables, chain, False)

    # Complex expression — try to follow inner column refs into CTEs to find
    # underlying source tables. We don't try to attribute one source field;
    # we record the expression verbatim and the tables it draws from.
    cte_name = _from_target_cte(select.from_text, ctes)
    tables: List[str] = []
    if cte_name:
        inner_select = parse_select(ctes[cte_name])
        tables.extend(_collect_tables_recursive(inner_select, ctes, set()))
    tables.extend(extract_tables(select.from_text, set(ctes.keys())))
    # Deduplicate, preserve order
    seen: set = set()
    uniq: List[str] = []
    for t in tables:
        if t not in seen:
            seen.add(t)
            uniq.append(t)
    return Lineage(
        source_field=alias or simple_col_name(expr),
        source_tables=uniq,
        transform_chain=chain,
        is_constant=False,
    )


def _from_target_cte(
    from_text: str, ctes: "OrderedDict[str, str]"
) -> Optional[str]:
    """Return the CTE name that the outermost FROM points to, if any."""
    # Strip leading parens and look at the first identifier token.
    text = from_text.strip()
    m = re.match(r"\(?\s*([A-Za-z_][A-Za-z0-9_]*)\b", text)
    if not m:
        return None
    name = m.group(1)
    return name if name in ctes else None


def _collect_tables_recursive(
    select: SelectBody,
    ctes: "OrderedDict[str, str]",
    visited: set,
) -> List[str]:
    cte_target = _from_target_cte(select.from_text, ctes)
    if cte_target and cte_target not in visited:
        visited.add(cte_target)
        inner = parse_select(ctes[cte_target])
        return _collect_tables_recursive(inner, ctes, visited)
    return extract_tables(select.from_text, set(ctes.keys()))


# ---------------------------------------------------------------------------
# Stage building
# ---------------------------------------------------------------------------


@dataclass
class StageQuery:
    label: str
    target_table: str
    raw_query: str
    ctes: "OrderedDict[str, str]"
    outer_select: SelectBody
    config_source_tables: List[str]


def _load_resolved(json_path: Path, props_path: Optional[Path], env: str) -> dict:
    payload = json.loads(json_path.read_text(encoding="utf-8"), strict=False)
    params: Dict[str, str] = {}
    if props_path and props_path.is_file():
        params = parse_properties(props_path.read_text(encoding="utf-8"), env)
    return substitute_in_obj(payload, params)


def build_stage(
    label: str,
    json_path: Path,
    properties_path: Optional[Path],
    env: str = "dev",
) -> StageQuery:
    resolved = _load_resolved(json_path, properties_path, env)
    cfgs = resolved.get("inputConfigurations") or []
    if not cfgs or not isinstance(cfgs[0], dict):
        raise ValueError(f"{json_path}: missing inputConfigurations[0].")
    cfg = cfgs[0]
    target_table = str(cfg.get("hiveTargetTableName") or "")
    raw_query = str(cfg.get("targetQuery") or "")
    ctes, body_after_with = parse_ctes(raw_query)
    outer = parse_select(body_after_with)
    src_tables: List[str] = []
    for entry in (cfg.get("sourceTables") or []):
        if isinstance(entry, str):
            for t in entry.split(","):
                t = t.strip()
                if t:
                    src_tables.append(t)
    return StageQuery(
        label=label,
        target_table=target_table,
        raw_query=raw_query,
        ctes=ctes,
        outer_select=outer,
        config_source_tables=src_tables,
    )


# ---------------------------------------------------------------------------
# Coalescing
# ---------------------------------------------------------------------------


@dataclass
class STTMRow:
    source_object: str
    source_field: str
    target_table: str
    target_field: str
    transformation_logic: str
    notes: str


def _staging_alias_map(stage: StageQuery) -> Dict[str, Lineage]:
    """For each output of the staging stage, resolve back to original src."""
    out: Dict[str, Lineage] = {}
    for expr, alias in stage.outer_select.columns:
        key = (alias or simple_col_name(expr)).lower()
        out[key] = resolve_alias_in_select(
            alias or simple_col_name(expr),
            stage.outer_select,
            stage.ctes,
        )
    return out


def coalesce(staging: StageQuery, final: StageQuery) -> List[STTMRow]:
    """Return STTM rows for the final stage, with staging hops elided."""
    staging_map = _staging_alias_map(staging)
    rows: List[STTMRow] = []
    for expr, alias in final.outer_select.columns:
        target_field = (alias or simple_col_name(expr)).upper()
        # Constants / parameters
        if _is_constant_expr(expr):
            rows.append(STTMRow(
                source_object="(constant)",
                source_field="",
                target_table=final.target_table,
                target_field=target_field,
                transformation_logic=_normalize_ws(expr),
                notes="Literal / parameter",
            ))
            continue

        # Bare column ref reading from staging
        if is_simple_col_ref(expr):
            col = simple_col_name(expr)
            lineage = staging_map.get(col.lower())
            if lineage is None:
                # Not found in staging map — fall back to final's FROM tables.
                rows.append(STTMRow(
                    source_object="; ".join(extract_tables(
                        final.outer_select.from_text, set(final.ctes.keys())
                    )) or final.target_table,
                    source_field=col,
                    target_table=final.target_table,
                    target_field=target_field,
                    transformation_logic="DIRECT",
                    notes="Column not found in staging output; using final FROM",
                ))
                continue
            chain = list(lineage.transform_chain)
            # Add the final-stage rename if it adds info
            final_rename = ""
            if alias and alias.lower() != col.lower():
                final_rename = f"{target_field} = {col}"
            transform = " | ".join([t for t in [final_rename] + chain if t]) or "DIRECT"
            sources = lineage.source_tables or staging.config_source_tables
            rows.append(STTMRow(
                source_object="; ".join(sources) or "(unknown)",
                source_field=lineage.source_field or col,
                target_table=final.target_table,
                target_field=target_field,
                transformation_logic=transform,
                notes="Coalesced through staging" if chain else "Direct passthrough via staging",
            ))
            continue

        # Complex expression in the final query — record verbatim, source =
        # final's resolved FROM tables.
        tables = extract_tables(final.outer_select.from_text, set(final.ctes.keys()))
        rows.append(STTMRow(
            source_object="; ".join(tables) or final.target_table,
            source_field="(expression)",
            target_table=final.target_table,
            target_field=target_field,
            transformation_logic=_normalize_ws(expr),
            notes="Derived in final stage",
        ))
    return rows


# ---------------------------------------------------------------------------
# Workbook writer
# ---------------------------------------------------------------------------

STTM_COLUMNS = [
    "Source Object",
    "Source Field",
    "Target Table",
    "Target Field",
    "Transformation Logic",
    "Notes",
]

_HEADER_FILL = PatternFill("solid", fgColor="1F4E78")
_HEADER_FONT = Font(bold=True, color="FFFFFF")


def _style(ws, header_count: int, row_count: int) -> None:
    for cell in ws[1]:
        cell.font = _HEADER_FONT
        cell.fill = _HEADER_FILL
        cell.alignment = Alignment(horizontal="center", vertical="center")
    ws.freeze_panes = "A2"
    if row_count:
        ws.auto_filter.ref = f"A1:{get_column_letter(header_count)}{row_count + 1}"
    for col_idx, col_cells in enumerate(ws.columns, start=1):
        longest = 0
        for cell in col_cells:
            value = "" if cell.value is None else str(cell.value)
            if len(value) > longest:
                longest = len(value)
        ws.column_dimensions[get_column_letter(col_idx)].width = min(
            max(14, longest + 2), 80
        )


def write_workbook(rows: List[STTMRow], output_path: Path) -> Path:
    wb = Workbook()
    ws = wb.active
    ws.title = "STTM"
    ws.append(STTM_COLUMNS)
    for r in rows:
        ws.append([
            r.source_object,
            r.source_field,
            r.target_table,
            r.target_field,
            r.transformation_logic,
            r.notes,
        ])
    _style(ws, len(STTM_COLUMNS), len(rows))
    output_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output_path)
    return output_path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_pair(value: str) -> Tuple[str, str]:
    parts = [p.strip() for p in value.split(",")]
    if len(parts) == 1:
        return parts[0], ""
    if len(parts) == 2:
        return parts[0], parts[1]
    raise argparse.ArgumentTypeError(
        f"expected 'config.json[,props.properties]', got: {value!r}"
    )


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--staging", required=True, type=_parse_pair, metavar="JSON[,PROPS]",
                   help="Staging stage spec (intermediate table not emitted).")
    p.add_argument("--final", required=True, type=_parse_pair, metavar="JSON[,PROPS]",
                   help="Final stage spec (target of the STTM).")
    p.add_argument("--env", default="dev",
                   choices=["dev", "sit", "uat", "else"],
                   help="Properties env block (default: dev).")
    p.add_argument("-o", "--output", default="Coalesced_STTM.xlsx",
                   help="Output xlsx path (default: Coalesced_STTM.xlsx).")
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    staging_json, staging_props = args.staging
    final_json, final_props = args.final
    for label, p in (("staging", staging_json), ("final", final_json)):
        if not Path(p).is_file():
            print(f"ERROR: {label} JSON not found: {p}", file=sys.stderr)
            return 2
    try:
        staging = build_stage(
            "staging", Path(staging_json),
            Path(staging_props) if staging_props else None,
            env=args.env,
        )
        final = build_stage(
            "final", Path(final_json),
            Path(final_props) if final_props else None,
            env=args.env,
        )
    except (json.JSONDecodeError, ValueError) as exc:
        print(f"ERROR: failed to parse inputs: {exc}", file=sys.stderr)
        return 3
    rows = coalesce(staging, final)
    out_path = Path(args.output)
    written = write_workbook(rows, out_path)
    print(
        f"Wrote coalesced STTM: {written} "
        f"({len(rows)} target column(s); staging table "
        f"{staging.target_table} elided)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
