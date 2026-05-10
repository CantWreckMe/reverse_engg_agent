"""Repository-driven STTM agent.

Given a config file describing a GitHub repo and a target table name, the
agent will:

1. Clone (or update a cache of) the repo using a Personal Access Token.
2. Locate the folder whose basename matches ``table_name`` (case-insensitive).
3. Pair every ``*.json`` with its sibling ``*.properties`` file.
4. Classify each pair as **staging** (filename stem ends in any
   ``staging_suffix`` such as ``_fnl`` or contains ``_temp``) or **final**
   (no such hint).
5. For each properties file, read the requested env block (``else`` ==
   prod by default) and substitute ``%PLACEHOLDER%`` tokens into the JSON.
6. Walk the staging stages' ``targetQuery`` SQL with the CTE-aware
   lineage parser from :mod:`adapters.coalesced_sttm` and merge them into
   a single alias map that points at original source tables.
7. Coalesce the final stage against that map, dropping audit columns whose
   target name begins with any prefix in ``audit_prefixes`` (default
   ``['CAP_']``).
8. Write a styled ``STTM`` workbook with a ``Transformation Logic`` column.

Usage:
    python agents/repo_sttm_agent.py --config config/sttm_agent.json
    python agents/repo_sttm_agent.py --config <cfg> --table t_dsri --output out.xlsx
"""
from __future__ import annotations

import argparse
import json
import logging
import csv
import os
import re
import shutil
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
import zipfile
from dataclasses import dataclass, field
from pathlib import Path
from typing import Dict, List, Optional, Tuple, Union

# Allow running from repo root.
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from adapters.coalesced_sttm import (  # noqa: E402
    Lineage,
    STTMRow,
    StageQuery,
    _is_constant_expr,
    _staging_alias_map,
    build_stage,
    extract_tables,
    is_simple_col_ref,
    simple_col_name,
    write_workbook,
)


logger = logging.getLogger("repo_sttm_agent")


# ---------------------------------------------------------------------------
# Config
# ---------------------------------------------------------------------------


@dataclass
class AgentConfig:
    repo_url: str = ""
    pat: str = ""           # Prefer setting GITHUB_TOKEN env var instead.
    ref: str = ""            # branch / tag / commit; empty = default branch
    local_path: str = ""    # if set, skip git clone and read from disk
    table_name: Union[str, List[str]] = ""   # str or list of table folder names
    env: str = "else"        # which properties block to use; 'else' = prod
    staging_suffixes: List[str] = field(default_factory=lambda: ["_fnl"])
    staging_substrings: List[str] = field(default_factory=lambda: ["_temp"])
    audit_prefixes: List[str] = field(default_factory=lambda: ["CAP_"])
    output: str = "output/{table}_STTM.xlsx"
    cache_dir: str = ""      # if set, clone here for reuse; else temp dir
    app_name: str = ""      # used as prefix for the four graph CSV files
    graph_dir: str = "output"  # where the four graph CSVs are written / appended
    # --- Neo4j load (edition-agnostic, uses Bolt) -----------------------
    neo4j_enabled: bool = False
    neo4j_uri: str = ""            # e.g. bolt://localhost:7687, neo4j://host:7687, neo4j+s://...
    neo4j_user: str = "neo4j"
    neo4j_password: str = ""      # falls back to NEO4J_PASSWORD env var
    neo4j_database: str = ""      # blank = server default (works on Community)
    neo4j_batch_size: int = 1000
    neo4j_wipe: bool = False        # if true, MATCH (n) DETACH DELETE n before load

    @classmethod
    def from_path(cls, path: Path) -> "AgentConfig":
        with path.open("r", encoding="utf-8") as f:
            payload = json.load(f)
        return cls.from_dict(payload)

    @classmethod
    def from_dict(cls, payload: Dict) -> "AgentConfig":
        gh = payload.get("github") or {}
        nj = payload.get("neo4j") or {}
        raw_table = payload.get("table_name", "")
        if isinstance(raw_table, list):
            tables: Union[str, List[str]] = [str(t) for t in raw_table if str(t).strip()]
        else:
            tables = str(raw_table)
        return cls(
            repo_url=str(gh.get("repo_url", "")),
            pat=str(gh.get("pat", "") or os.environ.get("GITHUB_TOKEN", "")),
            ref=str(gh.get("ref", "")),
            local_path=str(payload.get("local_path", "")),
            table_name=tables,
            env=str(payload.get("env", "else")),
            staging_suffixes=list(payload.get("staging_suffixes", ["_fnl"])),
            staging_substrings=list(payload.get("staging_substrings", ["_temp"])),
            audit_prefixes=list(payload.get("audit_prefixes", ["CAP_"])),
            output=str(payload.get("output", "output/{table}_STTM.xlsx")),
            cache_dir=str(payload.get("cache_dir", "")),
            app_name=str(payload.get("app_name", "")),
            graph_dir=str(payload.get("graph_dir", "output")),
            neo4j_enabled=bool(nj.get("enabled", False)),
            neo4j_uri=str(nj.get("uri", "")),
            neo4j_user=str(nj.get("user", "neo4j")),
            neo4j_password=str(nj.get("password", "") or os.environ.get("NEO4J_PASSWORD", "")),
            neo4j_database=str(nj.get("database", "")),
            neo4j_batch_size=int(nj.get("batch_size", 1000)),
            neo4j_wipe=bool(nj.get("wipe", False)),
        )


# ---------------------------------------------------------------------------
# Git clone
# ---------------------------------------------------------------------------


def _auth_url(repo_url: str, pat: str) -> str:
    """Embed a PAT in an https URL without logging it."""
    if not pat or not repo_url.startswith("https://"):
        return repo_url
    parsed = urllib.parse.urlsplit(repo_url)
    netloc = f"{urllib.parse.quote(pat, safe='')}@{parsed.hostname}"
    if parsed.port:
        netloc += f":{parsed.port}"
    return urllib.parse.urlunsplit((parsed.scheme, netloc, parsed.path, "", ""))


def _scrub(msg: str, pat: str) -> str:
    if pat:
        return msg.replace(pat, "***")
    return msg


def _parse_owner_repo(repo_url: str) -> Tuple[str, str]:
    """Extract (owner, repo) from a github https URL."""
    parsed = urllib.parse.urlsplit(repo_url)
    parts = [p for p in parsed.path.strip("/").split("/") if p]
    if len(parts) < 2:
        raise ValueError(f"Cannot parse owner/repo from {repo_url!r}")
    owner, repo = parts[0], parts[1]
    if repo.endswith(".git"):
        repo = repo[:-4]
    return owner, repo


def download_zipball(cfg: AgentConfig, target_dir: Path) -> Path:
    """Download repo as a zipball via GitHub REST API and extract.

    Used when ``git`` is unavailable. Requires ``cfg.pat`` for private
    repos (PAT is sent as Bearer token; never in URL).
    """
    owner, repo = _parse_owner_repo(cfg.repo_url)
    ref = cfg.ref or ""
    api_url = f"https://api.github.com/repos/{owner}/{repo}/zipball"
    if ref:
        api_url += f"/{urllib.parse.quote(ref, safe='')}"
    req = urllib.request.Request(api_url)
    req.add_header("Accept", "application/vnd.github+json")
    req.add_header("X-GitHub-Api-Version", "2022-11-28")
    if cfg.pat:
        req.add_header("Authorization", f"Bearer {cfg.pat}")
    target_dir.mkdir(parents=True, exist_ok=True)
    try:
        with urllib.request.urlopen(req) as resp:  # noqa: S310 (https only)
            data = resp.read()
    except Exception as exc:  # urllib.error.URLError, HTTPError, etc.
        raise RuntimeError(_scrub(
            f"GitHub zipball download failed for {owner}/{repo}: {exc}",
            cfg.pat,
        )) from exc
    # Only wipe prior contents AFTER the download succeeds, so a failed
    # refresh doesn't destroy a previously-good cache.
    for child in list(target_dir.iterdir()):
        if child.is_dir():
            shutil.rmtree(child, ignore_errors=True)
        else:
            try:
                child.unlink()
            except OSError:
                pass
    zip_path = target_dir / "_repo.zip"
    zip_path.write_bytes(data)
    with zipfile.ZipFile(zip_path) as zf:
        zf.extractall(target_dir)
    zip_path.unlink(missing_ok=True)
    return target_dir


def clone_or_update(cfg: AgentConfig, target_dir: Path) -> Path:
    """Clone ``cfg.repo_url`` (with PAT auth) into ``target_dir``.

    Uses ``git`` if available; otherwise falls back to downloading a
    zipball through the GitHub REST API (stdlib only).
    """
    target_dir.mkdir(parents=True, exist_ok=True)
    git = shutil.which("git")
    if git is None:
        logger.info("git not found on PATH; using GitHub REST zipball fallback.")
        return download_zipball(cfg, target_dir)
    auth = _auth_url(cfg.repo_url, cfg.pat)
    if (target_dir / ".git").is_dir():
        try:
            subprocess.run(
                [git, "remote", "set-url", "origin", auth],
                cwd=target_dir, check=True, capture_output=True, text=True,
            )
            subprocess.run(
                [git, "fetch", "--quiet", "origin"],
                cwd=target_dir, check=True, capture_output=True, text=True,
            )
            ref = cfg.ref or "origin/HEAD"
            subprocess.run(
                [git, "checkout", "--quiet", ref],
                cwd=target_dir, check=True, capture_output=True, text=True,
            )
        except subprocess.CalledProcessError as exc:
            raise RuntimeError(_scrub(
                f"git update failed: {exc.stderr or exc.stdout}", cfg.pat,
            )) from exc
        return target_dir
    try:
        cmd = [git, "clone", "--depth", "1", "--quiet"]
        if cfg.ref:
            cmd += ["--branch", cfg.ref]
        cmd += [auth, str(target_dir)]
        subprocess.run(cmd, check=True, capture_output=True, text=True)
    except subprocess.CalledProcessError as exc:
        raise RuntimeError(_scrub(
            f"git clone failed: {exc.stderr or exc.stdout}", cfg.pat,
        )) from exc
    return target_dir


# ---------------------------------------------------------------------------
# Repo discovery
# ---------------------------------------------------------------------------


def find_table_folder(root: Path, table_name: str) -> Path:
    """Return the folder under ``root`` whose basename matches ``table_name``.

    The match is case-insensitive. Raises ``FileNotFoundError`` if absent.
    """
    target = table_name.strip().lower()
    matches: List[Path] = []
    for p in root.rglob("*"):
        if p.is_dir() and p.name.lower() == target:
            matches.append(p)
    if not matches:
        raise FileNotFoundError(
            f"No folder named {table_name!r} found under {root}"
        )
    # Prefer the shallowest match
    matches.sort(key=lambda x: len(x.parts))
    return matches[0]


@dataclass
class StagePair:
    label: str
    json_path: Path
    properties_path: Optional[Path]
    is_staging: bool


def _is_staging_name(stem: str, suffixes: List[str], substrings: List[str]) -> bool:
    s = stem.lower()
    for suf in suffixes:
        if s.endswith(suf.lower()):
            return True
    for sub in substrings:
        if sub.lower() in s:
            return True
    return False


def discover_pairs(folder: Path, cfg: AgentConfig) -> Tuple[List[StagePair], StagePair]:
    """Return (staging_pairs, final_pair) for files inside ``folder``.

    Each ``*.json`` is paired with its like-named ``*.properties`` if one
    exists alongside it. Raises ``ValueError`` when zero or multiple final
    candidates are found.
    """
    json_files = sorted(p for p in folder.rglob("*.json"))
    if not json_files:
        raise FileNotFoundError(f"No .json files in {folder}")
    props_by_stem: Dict[str, Path] = {
        p.stem.lower(): p for p in folder.rglob("*.properties")
    }
    pairs: List[StagePair] = []
    for j in json_files:
        is_staging = _is_staging_name(
            j.stem, cfg.staging_suffixes, cfg.staging_substrings,
        )
        pairs.append(StagePair(
            label=j.stem,
            json_path=j,
            properties_path=props_by_stem.get(j.stem.lower()),
            is_staging=is_staging,
        ))
    finals = [p for p in pairs if not p.is_staging]
    stagings = [p for p in pairs if p.is_staging]
    if len(finals) != 1:
        raise ValueError(
            f"Expected exactly one final-table JSON in {folder}, "
            f"found {len(finals)}: {[f.label for f in finals]}"
        )
    return stagings, finals[0]


def _scan_json_targets(root: Path) -> List[Tuple[Path, str, List[str]]]:
    """Index every parseable ``*.json`` in the repo as
    ``(json_path, hiveTargetTableName, sourceTables)`` records, one row per
    ``inputConfigurations`` entry. Files that don't match the expected
    shape are silently skipped.
    """
    out: List[Tuple[Path, str, List[str]]] = []
    for jp in root.rglob("*.json"):
        try:
            with jp.open("r", encoding="utf-8") as f:
                payload = json.load(f, strict=False)
        except (OSError, ValueError):
            continue
        if not isinstance(payload, dict):
            continue
        cfgs = payload.get("inputConfigurations") or []
        if not isinstance(cfgs, list):
            continue
        for c in cfgs:
            if not isinstance(c, dict):
                continue
            tgt = str(c.get("hiveTargetTableName", "")).strip()
            if not tgt:
                continue
            raw_srcs = c.get("sourceTables") or []
            srcs = [str(s).strip() for s in raw_srcs if str(s).strip()]
            out.append((jp, tgt, srcs))
    return out


def discover_table_pairs(
    repo_root: Path, table_name: str, cfg: AgentConfig,
) -> Tuple[List[StagePair], StagePair]:
    """Locate the JSON producing ``table_name`` anywhere in the repo and
    walk its ``sourceTables`` chain to collect any staging JSONs.

    Matching is by the trailing segment of ``hiveTargetTableName``
    (case-insensitive), so ``%TEMP_DATABASE%.t_dsri`` matches
    ``cap_dataproducts.t_dsri`` matches ``t_dsri``. Properties files are
    paired by stem from anywhere in the repo.
    """
    index = _scan_json_targets(repo_root)
    if not index:
        raise FileNotFoundError(
            f"No JSON files with 'inputConfigurations' under {repo_root}"
        )
    target_key = _normalize_table_key(table_name)
    finals = [e for e in index if _normalize_table_key(e[1]) == target_key]
    if not finals:
        raise FileNotFoundError(
            f"No JSON has hiveTargetTableName matching {table_name!r}"
        )
    if len(finals) > 1:
        # Prefer entries whose filename stem doesn't look like a staging file.
        non_staging = [
            e for e in finals
            if not _is_staging_name(e[0].stem, cfg.staging_suffixes, cfg.staging_substrings)
        ]
        if len(non_staging) == 1:
            finals = non_staging
        else:
            paths = sorted({str(e[0]) for e in finals})
            raise ValueError(
                f"Multiple JSONs target {table_name!r}: {paths}. "
                "Disambiguate by adjusting staging_suffixes/staging_substrings."
            )
    final_path, _final_target, final_sources = finals[0]

    by_target: Dict[str, List[Tuple[Path, str, List[str]]]] = {}
    for entry in index:
        by_target.setdefault(_normalize_table_key(entry[1]), []).append(entry)

    # BFS the source-table chain starting at the final's sources. Every
    # target-table that matches a JSON we know about becomes a staging
    # stage. Visit each json file at most once.
    staging_chain: List[Path] = []
    seen = {final_path}
    queue: List[List[str]] = [list(final_sources)]
    while queue:
        for src in queue.pop(0):
            key = _normalize_table_key(src)
            for entry in by_target.get(key, []):
                if entry[0] in seen:
                    continue
                seen.add(entry[0])
                staging_chain.append(entry[0])
                queue.append(entry[2])
    # Sibling fallback: real-world configs sometimes have typos in the
    # sourceTables / hiveTargetTableName link (e.g. final reads
    # 't_dsri_fnl' but staging writes 't_dsrl_fnl'). Pick up any JSON in
    # the same directory as the final whose filename matches the staging
    # pattern, so the chain isn't lost to a typo.
    sibling_dir = final_path.parent
    for sib in sorted(sibling_dir.glob("*.json")):
        if sib in seen:
            continue
        if _is_staging_name(sib.stem, cfg.staging_suffixes, cfg.staging_substrings):
            seen.add(sib)
            staging_chain.append(sib)
    # We discovered shallowest -> deepest; build_staging_alias_index needs
    # deepest first so each new stage can dereference into earlier maps.
    staging_chain.reverse()

    props_by_stem: Dict[str, Path] = {
        p.stem.lower(): p for p in repo_root.rglob("*.properties")
    }
    staging_pairs = [
        StagePair(
            label=p.stem,
            json_path=p,
            properties_path=props_by_stem.get(p.stem.lower()),
            is_staging=True,
        )
        for p in staging_chain
    ]
    final_pair = StagePair(
        label=final_path.stem,
        json_path=final_path,
        properties_path=props_by_stem.get(final_path.stem.lower()),
        is_staging=False,
    )
    return staging_pairs, final_pair


# ---------------------------------------------------------------------------
# Multi-stage coalescing
# ---------------------------------------------------------------------------


def _normalize_table_key(name: str) -> str:
    """Return a comparable key for matching FROM tables to staging targets.

    We use the trailing path segment lowercase (drops db qualifier) so that
    placeholder-prefixed names match resolved names — e.g.
    ``%TEMP_DATABASE%.t_dsri_fnl`` and ``cap_dataproducts_temp.t_dsri_fnl``
    both reduce to ``t_dsri_fnl``.
    """
    seg = name.strip().rstrip(",").split(".")[-1]
    return seg.strip().lower()


def _resolve_lineage_against_maps(
    lineage: Lineage,
    maps: List[Tuple[str, Dict[str, Lineage], List[str]]],
    visited: Optional[set] = None,
    depth: int = 0,
) -> Lineage:
    """If ``lineage`` points at a known staging table, replace it with the
    deeper lineage from that staging stage's alias map."""
    visited = visited or set()
    if depth > 8 or not lineage.source_tables or not lineage.source_field:
        return lineage
    field_key = lineage.source_field.lower()
    for tbl in lineage.source_tables:
        tkey = _normalize_table_key(tbl)
        for stage_table, alias_map, _src in maps:
            if _normalize_table_key(stage_table) != tkey:
                continue
            inner = alias_map.get(field_key)
            if not inner:
                continue
            sig = (tkey, field_key)
            if sig in visited:
                continue
            visited.add(sig)
            deeper = _resolve_lineage_against_maps(
                inner, maps, visited, depth + 1,
            )
            merged_tables: List[str] = []
            for t in deeper.source_tables:
                if t not in merged_tables:
                    merged_tables.append(t)
            for t in lineage.source_tables:
                if _normalize_table_key(t) != tkey and t not in merged_tables:
                    merged_tables.append(t)
            return Lineage(
                source_field=deeper.source_field or lineage.source_field,
                source_tables=merged_tables,
                transform_chain=list(lineage.transform_chain) + list(deeper.transform_chain),
                is_constant=False,
            )
    return lineage


def build_staging_alias_index(
    staging_stages: List[StageQuery],
) -> List[Tuple[str, Dict[str, Lineage], List[str]]]:
    """Return ``[(target_table, {alias_lower: Lineage}, source_tables)]``.

    Each Lineage is already resolved through prior staging stages, and
    ``source_tables`` lists the original tables the staging stage reads
    from (used as a fallback source object for unmatched final columns).
    """
    maps: List[Tuple[str, Dict[str, Lineage], List[str]]] = []
    for stage in staging_stages:
        raw = _staging_alias_map(stage)
        resolved: Dict[str, Lineage] = {}
        for alias_key, lineage in raw.items():
            resolved[alias_key] = _resolve_lineage_against_maps(lineage, maps)
        sources = list(stage.config_source_tables or [])
        if not sources:
            for cte_body in stage.ctes.values():
                sources.extend(extract_tables(cte_body.from_text, set(stage.ctes.keys())))
            sources.extend(extract_tables(stage.outer_select.from_text, set(stage.ctes.keys())))
            # de-duplicate while preserving order
            seen = set()
            sources = [s for s in sources if not (s in seen or seen.add(s))]
        maps.append((stage.target_table, resolved, sources))
    return maps


def coalesce_against_staging(
    final: StageQuery,
    staging_index: List[Tuple[str, Dict[str, Lineage], List[str]]],
    audit_prefixes: List[str],
) -> List[STTMRow]:
    """Resolve every final-stage column against the staging alias index.

    Skips columns whose target field begins with any audit prefix.
    """
    audit_lc = tuple(p.lower() for p in audit_prefixes)
    rows: List[STTMRow] = []
    final_from_tables = extract_tables(
        final.outer_select.from_text, set(final.ctes.keys()),
    )
    # Find which staging map (if any) the final FROM points at.
    primary_map: Optional[Dict[str, Lineage]] = None
    primary_sources: List[str] = []
    for stage_table, alias_map, src_tables in staging_index:
        for ft in final_from_tables:
            if _normalize_table_key(ft) == _normalize_table_key(stage_table):
                primary_map = alias_map
                primary_sources = src_tables
                break
        if primary_map is not None:
            break
    # Fallback: when there is exactly one staging stage, use it even if the
    # FROM table name doesn't match (defensive against typos / placeholders
    # that resolve differently in each properties file).
    if primary_map is None and len(staging_index) == 1:
        primary_map = staging_index[0][1]
        primary_sources = staging_index[0][2]

    # When a final column isn't found in the staging alias map, the true
    # source is the staging stage's underlying source tables (NOT the
    # staging table itself, which is just a transient intermediate).
    fallback_sources = primary_sources or final_from_tables

    for expr, alias in final.outer_select.columns:
        target_field = (alias or simple_col_name(expr)).upper()
        if any(target_field.lower().startswith(p) for p in audit_lc):
            continue

        if _is_constant_expr(expr):
            rows.append(STTMRow(
                source_object="(constant)",
                source_field="",
                target_table=final.target_table,
                target_field=target_field,
                transformation_logic=re.sub(r"\s+", " ", expr).strip(),
                notes="Literal / parameter",
            ))
            continue

        if is_simple_col_ref(expr) and primary_map is not None:
            col = simple_col_name(expr)
            lineage = primary_map.get(col.lower())
            if lineage is not None:
                lineage = _resolve_lineage_against_maps(lineage, staging_index)
                chain = list(lineage.transform_chain)
                rename = (
                    f"{target_field} = {col}"
                    if alias and alias.lower() != col.lower() else ""
                )
                transform = " | ".join(t for t in [rename] + chain if t) or "DIRECT"
                rows.append(STTMRow(
                    source_object="; ".join(lineage.source_tables) or "(unknown)",
                    source_field=lineage.source_field or col,
                    target_table=final.target_table,
                    target_field=target_field,
                    transformation_logic=transform,
                    notes="Coalesced through staging" if chain else "Direct passthrough via staging",
                ))
                continue
            rows.append(STTMRow(
                source_object="; ".join(fallback_sources) or final.target_table,
                source_field=col,
                target_table=final.target_table,
                target_field=target_field,
                transformation_logic="DIRECT",
                notes="Column not found in staging output; source inferred from staging inputs",
            ))
            continue

        # Complex expression in the final query.
        rows.append(STTMRow(
            source_object="; ".join(fallback_sources) or final.target_table,
            source_field="(expression)",
            target_table=final.target_table,
            target_field=target_field,
            transformation_logic=re.sub(r"\s+", " ", expr).strip(),
            notes="Derived in final stage",
        ))
    return rows


# ---------------------------------------------------------------------------
# Top-level run
# ---------------------------------------------------------------------------


def _normalize_table_names(value: Union[str, List[str]]) -> List[str]:
    """Normalize ``cfg.table_name`` to a list of non-empty names.

    Accepts a single string (optionally comma-separated) or a list.
    """
    if isinstance(value, list):
        items = [str(v).strip() for v in value]
    else:
        items = [p.strip() for p in str(value).split(",")]
    return [i for i in items if i]


def _process_one_table(
    cfg: AgentConfig, repo_root: Path, table_name: str,
) -> Path:
    staging_pairs, final_pair = discover_table_pairs(repo_root, table_name, cfg)
    logger.info(
        "[%s] final = %s; staging = %s",
        table_name, final_pair.json_path,
        [str(s.json_path) for s in staging_pairs],
    )
    staging_stages = [
        build_stage(p.label, p.json_path, p.properties_path, env=cfg.env)
        for p in staging_pairs
    ]
    final_stage = build_stage(
        final_pair.label, final_pair.json_path,
        final_pair.properties_path, env=cfg.env,
    )
    staging_index = build_staging_alias_index(staging_stages)
    rows = coalesce_against_staging(final_stage, staging_index, cfg.audit_prefixes)

    out_template = cfg.output or "output/{table}_STTM.xlsx"
    out_path = Path(out_template.format(table=table_name)).expanduser()
    if not out_path.is_absolute():
        out_path = Path.cwd() / out_path
    write_workbook(rows, out_path)
    logger.info(
        "[%s] Wrote %s (%d row(s); %d staging pair(s))",
        table_name, out_path, len(rows), len(staging_pairs),
    )
    if cfg.app_name:
        emit_graph_csvs(rows, cfg)
    return out_path


# ---------------------------------------------------------------------------
# Graph CSV emitters
# ---------------------------------------------------------------------------


_GRAPH_FILES = {
    # Node files — Neo4j admin-import header convention.
    # Each node has its own ID-space so the same string can refer to
    # different node types without collision.
    "databases": (
        "{app}_databases.csv",
        ["id:ID(Database)", "name", ":LABEL"],
    ),
    "tables": (
        "{app}_tables.csv",
        ["id:ID(Table)", "name", "database", ":LABEL"],
    ),
    "columns": (
        "{app}_columns.csv",
        ["id:ID(Column)", "name", "table", ":LABEL"],
    ),
    # Relationship files — typed START/END IDs reference the node spaces.
    "col_table": (
        "{app}_Columnbelongstotable.csv",
        [":START_ID(Column)", ":END_ID(Table)", ":TYPE"],
    ),
    "tbl_db": (
        "{app}_Tablebelongstodatabase.csv",
        [":START_ID(Table)", ":END_ID(Database)", ":TYPE"],
    ),
}


def _split_table_qualifier(table: str) -> Tuple[str, str]:
    """Return ``(database, table)``. If unqualified, database is empty."""
    name = table.strip().rstrip(",")
    if "." in name:
        db, tbl = name.rsplit(".", 1)
        return db.strip(), tbl.strip()
    return "", name


_SQL_ALIAS_RE = re.compile(r"^[A-Za-z]$|^[A-Za-z]\d*$")


def _looks_like_sql_alias(qualified: str) -> bool:
    """Return True if ``qualified`` is a SQL alias.column ref masquerading
    as a table (e.g. ``a.cust_num``, ``e1.col``). Real schemas are longer
    than 2 characters in this codebase."""
    db, _tbl = _split_table_qualifier(qualified)
    if not db:
        return False
    return bool(_SQL_ALIAS_RE.match(db)) or len(db) <= 2


def _split_source_objects(source_object: str) -> List[str]:
    if not source_object:
        return []
    parts = [s.strip() for s in source_object.split(";")]
    return [
        p for p in parts
        if p and p not in {"(constant)", "(unknown)"}
        and not _looks_like_sql_alias(p)
    ]


def _read_existing_keys(path: Path, key_cols: List[int]) -> set:
    """Return the set of (col[i] for i in key_cols) tuples already in ``path``.

    Used to dedupe on append. Returns an empty set if the file doesn't
    exist or can't be read.
    """
    if not path.is_file():
        return set()
    seen: set = set()
    try:
        with path.open("r", encoding="utf-8", newline="") as f:
            reader = csv.reader(f)
            try:
                next(reader)  # skip header
            except StopIteration:
                return seen
            for row in reader:
                if not any(c.strip() for c in row):
                    continue
                try:
                    seen.add(tuple(row[i] for i in key_cols))
                except IndexError:
                    continue
    except OSError:
        pass
    return seen


def _append_rows(path: Path, header: List[str], new_rows: List[List[str]]) -> int:
    """Append ``new_rows`` to ``path``, writing the header if creating it.
    Returns the number of rows appended.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    file_existed = path.is_file()
    with path.open("a", encoding="utf-8", newline="") as f:
        writer = csv.writer(f)
        if not file_existed:
            writer.writerow(header)
        for r in new_rows:
            writer.writerow(r)
    return len(new_rows)


def emit_graph_csvs(rows: List[STTMRow], cfg: AgentConfig) -> Dict[str, int]:
    """Append (or create) the Neo4j-importable graph CSVs for ``cfg.app_name``.

    Output is shaped for ``neo4j-admin database import`` (and equally usable
    by Cypher ``LOAD CSV``):

    * Node files use ``id:ID(<NodeLabel>)`` headers and a ``:LABEL`` column.
    * Relationship files use ``:START_ID(<NodeLabel>)`` /
      ``:END_ID(<NodeLabel>)`` / ``:TYPE`` headers.
    * Column ids are fully-qualified (``db.table.column``) so the same
      column name in two tables maps to distinct nodes.

    Re-runs are idempotent: existing rows are deduped on the unique key
    columns (node id, or START+END+TYPE for relationships).

    Returns a mapping ``{key: rows_appended}`` for logging.
    """
    if not cfg.app_name:
        return {}
    out_dir = Path(cfg.graph_dir or "output").expanduser()
    if not out_dir.is_absolute():
        out_dir = Path.cwd() / out_dir

    # --- de-dup within this run ---------------------------------------
    db_set: List[str] = []                                # database ids
    table_rows: List[Tuple[str, str, str]] = []           # (id, name, db)
    column_rows: List[Tuple[str, str, str]] = []          # (id, name, table_id)
    col_to_tbl: List[Tuple[str, str]] = []                # (col_id, table_id)
    tbl_to_db: List[Tuple[str, str]] = []                 # (table_id, db_id)
    seen_db: set = set()
    seen_t: set = set()
    seen_c: set = set()
    seen_ct: set = set()
    seen_td: set = set()

    def add_table(qualified: str) -> Optional[str]:
        """Register a table; returns the qualified id or None if invalid."""
        db, tbl = _split_table_qualifier(qualified)
        if not tbl:
            return None
        full = f"{db}.{tbl}" if db else tbl
        if full not in seen_t:
            seen_t.add(full)
            table_rows.append((full, tbl, db))
        if db:
            if db not in seen_db:
                seen_db.add(db)
                db_set.append(db)
            if (full, db) not in seen_td:
                seen_td.add((full, db))
                tbl_to_db.append((full, db))
        return full

    def add_column(qualified_table: str, column: str) -> None:
        if not column or column == "(expression)":
            return
        full_tbl = add_table(qualified_table)
        if not full_tbl:
            return
        col_id = f"{full_tbl}.{column}"
        if col_id not in seen_c:
            seen_c.add(col_id)
            column_rows.append((col_id, column, full_tbl))
        if (col_id, full_tbl) not in seen_ct:
            seen_ct.add((col_id, full_tbl))
            col_to_tbl.append((col_id, full_tbl))

    for r in rows:
        # Target side
        add_table(r.target_table)
        add_column(r.target_table, r.target_field)
        # Source side (may have multiple tables joined by ';')
        for src_tbl in _split_source_objects(r.source_object):
            add_table(src_tbl)
            add_column(src_tbl, r.source_field)

    counts: Dict[str, int] = {}

    # databases.csv — Database nodes (id, name, :LABEL)
    name, header = _GRAPH_FILES["databases"]
    p = out_dir / name.format(app=cfg.app_name)
    existing = _read_existing_keys(p, [0])
    new = [[d, d, "Database"] for d in db_set if (d,) not in existing]
    counts["databases"] = _append_rows(p, header, new)

    # tables.csv — Table nodes (id, name, database, :LABEL)
    name, header = _GRAPH_FILES["tables"]
    p = out_dir / name.format(app=cfg.app_name)
    existing = _read_existing_keys(p, [0])
    new = [[tid, tname, tdb, "Table"] for (tid, tname, tdb) in table_rows
           if (tid,) not in existing]
    counts["tables"] = _append_rows(p, header, new)

    # columns.csv — Column nodes (id, name, table, :LABEL)
    name, header = _GRAPH_FILES["columns"]
    p = out_dir / name.format(app=cfg.app_name)
    existing = _read_existing_keys(p, [0])
    new = [[cid, cname, ctbl, "Column"] for (cid, cname, ctbl) in column_rows
           if (cid,) not in existing]
    counts["columns"] = _append_rows(p, header, new)

    # Columnbelongstotable.csv — :START_ID(Column), :END_ID(Table), :TYPE
    name, header = _GRAPH_FILES["col_table"]
    p = out_dir / name.format(app=cfg.app_name)
    existing = _read_existing_keys(p, [0, 1])
    new = [[c, t, "BELONGS_TO_TABLE"] for (c, t) in col_to_tbl
           if (c, t) not in existing]
    counts["col_table"] = _append_rows(p, header, new)

    # Tablebelongstodatabase.csv — :START_ID(Table), :END_ID(Database), :TYPE
    name, header = _GRAPH_FILES["tbl_db"]
    p = out_dir / name.format(app=cfg.app_name)
    existing = _read_existing_keys(p, [0, 1])
    new = [[t, db, "BELONGS_TO_DATABASE"] for (t, db) in tbl_to_db
           if (t, db) not in existing]
    counts["tbl_db"] = _append_rows(p, header, new)

    logger.info(
        "[%s] graph CSVs appended: dbs=+%d tables=+%d columns=+%d "
        "col_table=+%d tbl_db=+%d (dir=%s)",
        cfg.app_name, counts["databases"], counts["tables"], counts["columns"],
        counts["col_table"], counts["tbl_db"], out_dir,
    )
    return counts


def run(cfg: AgentConfig) -> List[Path]:
    """Execute the agent end-to-end. Returns the list of output workbook paths
    (one per table in ``cfg.table_name``)."""
    tables = _normalize_table_names(cfg.table_name)
    if not tables:
        raise ValueError("config.table_name is required (string or non-empty list).")
    if not cfg.local_path and not cfg.repo_url:
        raise ValueError("config requires either 'local_path' or 'github.repo_url'.")

    if cfg.local_path:
        repo_root = Path(cfg.local_path).expanduser().resolve()
        if not repo_root.is_dir():
            raise FileNotFoundError(f"local_path not found: {repo_root}")
        clone_ctx = None
    else:
        if cfg.cache_dir:
            target = Path(cfg.cache_dir).expanduser().resolve()
            target.mkdir(parents=True, exist_ok=True)
            clone_or_update(cfg, target)
            repo_root = target
            clone_ctx = None
        else:
            clone_ctx = tempfile.TemporaryDirectory(prefix="repo_sttm_")
            repo_root = Path(clone_ctx.name)
            clone_or_update(cfg, repo_root)

    try:
        outputs: List[Path] = []
        errors: List[str] = []
        for table in tables:
            try:
                outputs.append(_process_one_table(cfg, repo_root, table))
            except (FileNotFoundError, ValueError) as exc:
                logger.error("[%s] failed: %s", table, exc)
                errors.append(f"{table}: {exc}")
        if errors and not outputs:
            raise RuntimeError("All tables failed: " + "; ".join(errors))
        if cfg.neo4j_enabled and cfg.app_name and outputs:
            try:
                from agents.neo4j_loader import load_graph_csvs
                load_graph_csvs(cfg)
            except Exception as exc:
                logger.error("Neo4j load failed: %s", exc)
                raise
        return outputs
    finally:
        if clone_ctx is not None:
            clone_ctx.cleanup()


# ---------------------------------------------------------------------------
# CLI
# ---------------------------------------------------------------------------


def build_arg_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--config", required=True, help="Path to JSON config file.")
    p.add_argument("--table", help="Override config.table_name (comma-separated for multiple).")
    p.add_argument("--env", help="Override config.env (dev/sit/uat/else).")
    p.add_argument("--output", help="Override config.output.")
    p.add_argument("--local-path", help="Override config.local_path (skip git).")
    p.add_argument("--load-neo4j", action="store_true",
                   help="Force-enable the Neo4j loader (overrides neo4j.enabled=false).")
    p.add_argument("--no-load-neo4j", action="store_true",
                   help="Force-disable the Neo4j loader (overrides neo4j.enabled=true).")
    p.add_argument("-v", "--verbose", action="store_true")
    return p


def main(argv: Optional[List[str]] = None) -> int:
    args = build_arg_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(levelname)s %(name)s: %(message)s",
    )
    cfg_path = Path(args.config)
    if not cfg_path.is_file():
        print(f"ERROR: config not found: {cfg_path}", file=sys.stderr)
        return 2
    cfg = AgentConfig.from_path(cfg_path)
    if args.table:
        cfg.table_name = args.table
    if args.env:
        cfg.env = args.env
    if args.output:
        cfg.output = args.output
    if args.local_path:
        cfg.local_path = args.local_path
    if args.load_neo4j:
        cfg.neo4j_enabled = True
    if args.no_load_neo4j:
        cfg.neo4j_enabled = False
    try:
        outs = run(cfg)
    except (FileNotFoundError, ValueError, RuntimeError) as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 3
    for out in outs:
        print(f"Wrote STTM: {out}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
