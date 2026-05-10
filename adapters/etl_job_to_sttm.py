"""Adapter: build a multi-stage STTM workbook from ETL job-config JSON files
plus their accompanying ``.properties`` env files.

Each "stage" is a (config.json, properties) pair:
- The properties file is a bash script with per-env (`dev`/`sit`/`uat`/else)
  branches that export ``IngestionParam`` as a comma-separated KEY=VALUE
  list. We parse the chosen env's KEY=VALUE pairs.
- Those values are substituted into the JSON config wherever ``%KEY%``
  placeholders appear (sourceTables, hiveTargetTableName, targetQuery, ...).
- The final SELECT projection in ``targetQuery`` is parsed into one column
  per output field, with derived target name and a transformation rule.

Multiple stages chain naturally — e.g. an intermediate stage's
``hiveTargetTableName`` becomes the source of the next stage. The output
workbook gets one ``STTM_<stage>`` sheet per stage plus a combined
``STTM_All`` sheet and a ``Stages`` summary.

Usage:
    python adapters/etl_job_to_sttm.py \
        --stage DSRI_FNL.json,DSRI_FNL.properties \
        --stage DSRI.json,DSRI.properties \
        [--env dev] [-o output.xlsx]
"""
from __future__ import annotations

import argparse
import json
import re
import sys
from dataclasses import dataclass
from pathlib import Path
from typing import Dict, List, Optional, Tuple

# Allow running as a top-level script from the repo root.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from json_sttm_generator import (  # noqa: E402
    ColumnSpec,
    DataframeSpec,
    STTMSpec,
    STTM_COLUMNS,
    _HEADER_FILL,
    _HEADER_FONT,
    _autosize,
)

try:
    from openpyxl import Workbook
    from openpyxl.styles import Alignment
    from openpyxl.utils import get_column_letter
except ImportError as exc:  # pragma: no cover
    raise SystemExit(
        "openpyxl is required. Install with: pip install openpyxl"
    ) from exc


# ---------------------------------------------------------------------------
# Properties parser
# ---------------------------------------------------------------------------

VALID_ENVS = ("dev", "sit", "uat", "else")
_ENV_HEADER_RE = re.compile(
    r"\[\[\s*\$\{APP_STATE\}\s*=\s*'(?P<env>[a-z]+)'\s*\]\]",
    re.IGNORECASE,
)
_INGESTION_RE = re.compile(
    r'IngestionParam\s*=\s*"(?P<body>.*?)"\s*$',
    re.DOTALL | re.MULTILINE,
)


def _split_env_blocks(text: str) -> Dict[str, str]:
    """Split a bash properties script into ``{env: block_text}``.

    The ``else`` branch (no APP_STATE match) is keyed as ``else``.
    """
    # Find all env headers (if/elif lines) with their start positions.
    headers: List[Tuple[int, str]] = []
    for line_match in re.finditer(r"^(if|elif|else).*$", text, re.MULTILINE):
        line = line_match.group(0)
        env_m = _ENV_HEADER_RE.search(line)
        if env_m:
            headers.append((line_match.end(), env_m.group("env").lower()))
        elif line.strip().startswith("else"):
            headers.append((line_match.end(), "else"))

    blocks: Dict[str, str] = {}
    for i, (start, env) in enumerate(headers):
        end = headers[i + 1][0] if i + 1 < len(headers) else len(text)
        blocks[env] = text[start:end]
    return blocks


def _parse_kv_body(body: str) -> Dict[str, str]:
    """Parse a comma-separated KEY=VALUE body, tolerating embedded quotes
    (e.g. ``CAP_BUS_EFF_DT=""${RUN_DATE}""``) and shell expansions.

    We split on commas at top level (not inside quotes / backticks).
    """
    parts: List[str] = []
    buf: List[str] = []
    in_dq = False
    in_bt = False
    for ch in body:
        if ch == '"' and not in_bt:
            in_dq = not in_dq
            buf.append(ch)
        elif ch == "`" and not in_dq:
            in_bt = not in_bt
            buf.append(ch)
        elif ch == "," and not in_dq and not in_bt:
            parts.append("".join(buf))
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf)
    if tail:
        parts.append(tail)

    result: Dict[str, str] = {}
    for raw in parts:
        if "=" not in raw:
            continue
        key, _, value = raw.partition("=")
        key = key.strip()
        value = value.strip()
        # Strip wrapping double-quotes (one or two layers used in scripts).
        while len(value) >= 2 and value.startswith('"') and value.endswith('"'):
            value = value[1:-1]
        if key:
            result[key] = value
    return result


def parse_properties(text: str, env: str = "dev") -> Dict[str, str]:
    """Return the resolved ``IngestionParam`` map for the requested env.

    Falls back to the ``else`` branch when the requested env block is absent.
    """
    blocks = _split_env_blocks(text)
    block = blocks.get(env.lower()) or blocks.get("else") or ""
    m = _INGESTION_RE.search(block)
    if not m:
        return {}
    return _parse_kv_body(m.group("body"))


# ---------------------------------------------------------------------------
# Placeholder substitution
# ---------------------------------------------------------------------------

_PLACEHOLDER_RE = re.compile(r"%([A-Za-z_][A-Za-z0-9_]*)%")


def substitute_placeholders(value: str, params: Dict[str, str]) -> str:
    """Replace ``%KEY%`` tokens with ``params[KEY]`` when known.

    Unknown placeholders are left intact so reviewers can see what was not
    resolved.
    """
    def repl(m: re.Match) -> str:
        key = m.group(1)
        return params.get(key, m.group(0))
    return _PLACEHOLDER_RE.sub(repl, value)


def substitute_in_obj(obj, params: Dict[str, str]):
    """Recursively substitute placeholders in dict/list/str structures."""
    if isinstance(obj, str):
        return substitute_placeholders(obj, params)
    if isinstance(obj, dict):
        return {k: substitute_in_obj(v, params) for k, v in obj.items()}
    if isinstance(obj, list):
        return [substitute_in_obj(v, params) for v in obj]
    return obj


# ---------------------------------------------------------------------------
# SQL projection parser
# ---------------------------------------------------------------------------

_SELECT_LIST_RE = re.compile(
    r"select\s+(?P<cols>.+?)\s+from\s+",
    re.IGNORECASE | re.DOTALL,
)


def _split_top_level(select_list: str) -> List[str]:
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
    """Return ``(expression, alias)`` for one SELECT-list item."""
    text = item.strip()
    m = re.search(r"\s+as\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", text, re.IGNORECASE)
    if m:
        return text[: m.start()].strip(), m.group(1)
    m = re.search(r"\s+([A-Za-z_][A-Za-z0-9_]*)\s*$", text)
    if m and "(" not in text[m.start():]:
        return text[: m.start()].strip(), m.group(1)
    return text, text


def _final_select(query: str) -> Optional[str]:
    matches = list(_SELECT_LIST_RE.finditer(query))
    if not matches:
        return None
    return matches[-1].group("cols")


def columns_from_query(query: str) -> List[ColumnSpec]:
    cols_text = _final_select(query)
    if not cols_text:
        return []
    columns: List[ColumnSpec] = []
    for item in _split_top_level(cols_text):
        expr, alias = _split_expr_alias(item)
        is_derived = expr.lower().strip() != alias.lower().strip()
        columns.append(ColumnSpec(
            name=expr,
            type="string",
            nullable=True,
            target_name=alias.upper(),
            target_type="VARCHAR(4000)",
            transformation="DERIVED" if is_derived else "DIRECT",
            notes="Inferred from targetQuery final SELECT",
        ))
    return columns


# ---------------------------------------------------------------------------
# Stage model
# ---------------------------------------------------------------------------


@dataclass
class Stage:
    label: str
    json_path: Path
    properties_path: Optional[Path]
    env: str
    params: Dict[str, str]
    spec: STTMSpec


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


def build_stage(
    label: str,
    json_path: Path,
    properties_path: Optional[Path],
    env: str = "dev",
) -> Stage:
    # ``strict=False`` tolerates literal control chars (e.g. newlines inside
    # the targetQuery SQL string) that some hand-written configs contain.
    payload = json.loads(json_path.read_text(encoding="utf-8"), strict=False)
    if properties_path and properties_path.is_file():
        params = parse_properties(properties_path.read_text(encoding="utf-8"), env)
    else:
        params = {}
    resolved = substitute_in_obj(payload, params)

    app = str(resolved.get("app") or "")
    zone = str(resolved.get("zone") or "")
    source_system = " / ".join(x for x in (app, zone) if x) or label

    spec = STTMSpec(source_system=source_system, target_system="HIVE")
    for idx, cfg in enumerate(resolved.get("inputConfigurations") or []):
        if not isinstance(cfg, dict):
            continue
        target_table = str(cfg.get("hiveTargetTableName") or f"target_{idx}")
        df_name = "; ".join(_collect_source_tables(cfg)) or f"sources_{idx}"
        cols = columns_from_query(str(cfg.get("targetQuery") or ""))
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

    return Stage(
        label=label,
        json_path=json_path,
        properties_path=properties_path,
        env=env,
        params=params,
        spec=spec,
    )


# ---------------------------------------------------------------------------
# Workbook writer
# ---------------------------------------------------------------------------

STAGE_SUMMARY_COLUMNS: List[str] = [
    "Stage",
    "Env",
    "Source System",
    "Source Tables",
    "Target Table",
    "Column Count",
    "JSON File",
    "Properties File",
]


def _spec_rows(spec: STTMSpec, stage_label: str) -> List[List]:
    rows: List[List] = []
    for df in spec.dataframes:
        for col in df.columns:
            rows.append([
                stage_label,
                spec.source_system,
                df.name,
                col.name,
                col.type,
                "Y" if col.nullable else "N",
                "" if col.sample is None else col.sample,
                col.description,
                spec.target_system,
                df.resolved_target_table(),
                col.resolved_target_name(),
                col.resolved_target_type(),
                "Y" if col.resolved_target_nullable() else "N",
                col.transformation or "DIRECT",
                col.notes,
            ])
    return rows


def _style(ws, header_count: int, row_count: int) -> None:
    for cell in ws[1]:
        cell.font = _HEADER_FONT
        cell.fill = _HEADER_FILL
        cell.alignment = Alignment(horizontal="center", vertical="center")
    ws.freeze_panes = "A2"
    if row_count:
        ws.auto_filter.ref = f"A1:{get_column_letter(header_count)}{row_count + 1}"
    _autosize(ws)


def _safe_sheet_title(name: str) -> str:
    cleaned = re.sub(r"[\\/?*\[\]:]", "_", name)
    return cleaned[:28] or "Stage"


def write_workbook(stages: List[Stage], output_path: Path) -> Path:
    wb = Workbook()

    # Combined STTM_All sheet
    all_ws = wb.active
    all_ws.title = "STTM_All"
    all_headers = ["Stage"] + STTM_COLUMNS
    all_ws.append(all_headers)
    all_count = 0
    for st in stages:
        for row in _spec_rows(st.spec, st.label):
            all_ws.append(row)
            all_count += 1
    _style(all_ws, len(all_headers), all_count)

    # Per-stage sheets
    for st in stages:
        ws = wb.create_sheet(_safe_sheet_title(f"STTM_{st.label}"))
        ws.append(STTM_COLUMNS)
        rows = [r[1:] for r in _spec_rows(st.spec, st.label)]  # drop Stage col
        for r in rows:
            ws.append(r)
        _style(ws, len(STTM_COLUMNS), len(rows))

    # Stages summary
    summary_ws = wb.create_sheet("Stages")
    summary_ws.append(STAGE_SUMMARY_COLUMNS)
    for st in stages:
        sources = "; ".join(
            df.name for df in st.spec.dataframes
        )
        targets = "; ".join(
            df.resolved_target_table() for df in st.spec.dataframes
        )
        cols = sum(len(df.columns) for df in st.spec.dataframes)
        summary_ws.append([
            st.label,
            st.env,
            st.spec.source_system,
            sources,
            targets,
            cols,
            str(st.json_path),
            str(st.properties_path) if st.properties_path else "",
        ])
    _style(summary_ws, len(STAGE_SUMMARY_COLUMNS), len(stages))

    output_path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(output_path)
    return output_path


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def _parse_stage_arg(value: str) -> Tuple[str, str]:
    parts = [p.strip() for p in value.split(",")]
    if len(parts) == 1:
        return parts[0], ""
    if len(parts) == 2:
        return parts[0], parts[1]
    raise argparse.ArgumentTypeError(
        f"--stage expects 'config.json[,props.properties]', got: {value!r}"
    )


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument(
        "--stage", action="append", required=True, type=_parse_stage_arg,
        metavar="JSON[,PROPS]",
        help="Stage spec, repeatable. e.g. --stage DSRI_FNL.json,DSRI_FNL.properties",
    )
    p.add_argument(
        "--env", default="dev", choices=list(VALID_ENVS),
        help="Env block to read from properties (default: dev).",
    )
    p.add_argument(
        "-o", "--output", default="ETL_STTM.xlsx",
        help="Output xlsx path (default: ETL_STTM.xlsx)",
    )
    p.add_argument(
        "--label", action="append", default=None,
        help="Optional per-stage label (one per --stage).",
    )
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    stages: List[Stage] = []
    labels = args.label or []
    for i, (json_str, props_str) in enumerate(args.stage):
        json_path = Path(json_str)
        if not json_path.is_file():
            print(f"ERROR: stage JSON not found: {json_path}", file=sys.stderr)
            return 2
        props_path = Path(props_str) if props_str else None
        if props_path and not props_path.is_file():
            print(f"ERROR: properties file not found: {props_path}", file=sys.stderr)
            return 2
        label = labels[i] if i < len(labels) else json_path.stem
        try:
            stages.append(build_stage(label, json_path, props_path, env=args.env))
        except (json.JSONDecodeError, ValueError) as exc:
            print(f"ERROR: failed to parse {json_path}: {exc}", file=sys.stderr)
            return 3

    out_path = Path(args.output)
    written = write_workbook(stages, out_path)
    total_cols = sum(
        len(df.columns) for st in stages for df in st.spec.dataframes
    )
    print(
        f"Wrote STTM workbook: {written} "
        f"({len(stages)} stage(s), {total_cols} column(s))"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
