"""Edition-agnostic Neo4j loader for the graph CSVs produced by
``agents.repo_sttm_agent``.

This module reads the five CSVs ``<APP>_databases.csv``,
``<APP>_tables.csv``, ``<APP>_columns.csv``,
``<APP>_Columnbelongstotable.csv`` and ``<APP>_Tablebelongstodatabase.csv``
and pushes the data into Neo4j over Bolt using batched parameterized
``UNWIND ... MERGE`` statements.

Why this design?

* **Edition agnostic.** Bolt + parameterized Cypher is supported by Neo4j
  Community, Enterprise, AuraDB, Memgraph (Bolt), and any other widely
  used Bolt-speaking DB. We deliberately avoid ``LOAD CSV`` (which needs
  server-side filesystem access) and ``neo4j-admin database import``
  (which only runs on a stopped Enterprise/Community DB).
* **Idempotent.** Every node and relationship is ``MERGE``-ed on its
  unique id, so re-running the loader is safe and fast.
* **Optional dependency.** The ``neo4j`` driver is imported lazily so
  the rest of the agent still works without it installed.

Connection details come from the ``neo4j`` block in ``sttm_agent.json``
(see :class:`agents.repo_sttm_agent.AgentConfig`).
"""
from __future__ import annotations

import csv
import logging
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable, Dict, Iterable, List, Optional, Tuple


logger = logging.getLogger("repo_sttm_agent.neo4j")


# ---------------------------------------------------------------------------
# CSV file layout (mirrors agents.repo_sttm_agent._GRAPH_FILES)
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class NodeSpec:
    filename: str          # "<APP>_databases.csv" etc.
    label: str             # "Database"
    id_header: str         # "id:ID(Database)"
    prop_headers: Tuple[str, ...]   # extra columns to copy as node properties


@dataclass(frozen=True)
class RelSpec:
    filename: str
    rel_type: str          # "BELONGS_TO_TABLE"
    start_label: str
    start_header: str      # ":START_ID(Column)"
    end_label: str
    end_header: str


NODE_SPECS: Tuple[NodeSpec, ...] = (
    NodeSpec("{app}_databases.csv", "Database", "id:ID(Database)", ("name",)),
    NodeSpec("{app}_tables.csv", "Table", "id:ID(Table)", ("name", "database")),
    NodeSpec("{app}_columns.csv", "Column", "id:ID(Column)", ("name", "table")),
)


REL_SPECS: Tuple[RelSpec, ...] = (
    RelSpec(
        "{app}_Columnbelongstotable.csv", "BELONGS_TO_TABLE",
        "Column", ":START_ID(Column)",
        "Table", ":END_ID(Table)",
    ),
    RelSpec(
        "{app}_Tablebelongstodatabase.csv", "BELONGS_TO_DATABASE",
        "Table", ":START_ID(Table)",
        "Database", ":END_ID(Database)",
    ),
)


# ---------------------------------------------------------------------------
# CSV reader
# ---------------------------------------------------------------------------


def _read_csv(path: Path) -> Tuple[List[str], List[List[str]]]:
    """Return ``(header, rows)``; missing files yield empty data."""
    if not path.is_file():
        return [], []
    with path.open("r", encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        try:
            header = next(reader)
        except StopIteration:
            return [], []
        rows = [r for r in reader if any(c.strip() for c in r)]
    return header, rows


def _row_to_dict(header: List[str], row: List[str]) -> Dict[str, str]:
    return {header[i]: row[i] if i < len(row) else "" for i in range(len(header))}


def _batched(items: Iterable[Dict[str, Any]], size: int) -> Iterable[List[Dict[str, Any]]]:
    batch: List[Dict[str, Any]] = []
    for it in items:
        batch.append(it)
        if len(batch) >= size:
            yield batch
            batch = []
    if batch:
        yield batch


# ---------------------------------------------------------------------------
# Loader
# ---------------------------------------------------------------------------


@dataclass
class LoadCounts:
    nodes: Dict[str, int]
    relationships: Dict[str, int]

    def total(self) -> int:
        return sum(self.nodes.values()) + sum(self.relationships.values())


def _build_node_cypher(label: str, prop_keys: Tuple[str, ...]) -> str:
    """``UNWIND $rows AS r MERGE (n:Label {id:r.id}) SET n.k1=r.k1, ...``."""
    set_clause = ", ".join(f"n.{k} = r.{k}" for k in prop_keys)
    base = f"UNWIND $rows AS r MERGE (n:`{label}` {{id: r.id}})"
    return f"{base} SET {set_clause}" if set_clause else base


def _build_rel_cypher(rel: RelSpec) -> str:
    return (
        "UNWIND $rows AS r "
        f"MATCH (a:`{rel.start_label}` {{id: r.start_id}}), "
        f"(b:`{rel.end_label}` {{id: r.end_id}}) "
        f"MERGE (a)-[:`{rel.rel_type}`]->(b)"
    )


# Type for "anything that has a .session(...) context-manager returning a
# .run(query, params)-capable object". Defined loosely so tests can pass a
# fake driver without importing neo4j.
DriverLike = Any


def _open_driver(cfg) -> DriverLike:
    """Lazy-import the neo4j driver and return a connected Driver."""
    if not cfg.neo4j_uri:
        raise ValueError("neo4j.uri is required to load into Neo4j.")
    if not cfg.neo4j_password:
        raise ValueError(
            "neo4j.password is required (or set NEO4J_PASSWORD env var)."
        )
    try:
        from neo4j import GraphDatabase  # type: ignore[import-not-found]
    except ImportError as exc:  # pragma: no cover - exercised via env probe
        raise RuntimeError(
            "The 'neo4j' Python package is not installed. "
            "Install it with:  pip install neo4j"
        ) from exc
    return GraphDatabase.driver(
        cfg.neo4j_uri,
        auth=(cfg.neo4j_user, cfg.neo4j_password),
    )


def _session_kwargs(cfg) -> Dict[str, Any]:
    """Edition-agnostic session kwargs.

    On Enterprise / Aura / multi-DB Community 4.x+, ``database`` selects
    the target DB. On older / single-DB instances, leave it blank.
    """
    if cfg.neo4j_database:
        return {"database": cfg.neo4j_database}
    return {}


def load_graph_csvs(
    cfg,
    graph_dir: Optional[Path] = None,
    driver_factory: Optional[Callable[[Any], DriverLike]] = None,
) -> LoadCounts:
    """Load the five graph CSVs into Neo4j. Returns per-label/per-type counts.

    Parameters
    ----------
    cfg : AgentConfig
        Provides ``app_name``, ``graph_dir`` and the ``neo4j_*`` settings.
    graph_dir : Path, optional
        Override of ``cfg.graph_dir`` (mainly for tests).
    driver_factory : callable, optional
        Test seam — a callable ``(cfg) -> driver``. Defaults to
        :func:`_open_driver` which lazy-imports the real neo4j driver.
    """
    if not cfg.app_name:
        raise ValueError("config.app_name is required for the Neo4j loader.")
    src_dir = Path(graph_dir) if graph_dir else Path(cfg.graph_dir or "output")
    if not src_dir.is_absolute():
        src_dir = Path.cwd() / src_dir

    factory = driver_factory or _open_driver
    driver = factory(cfg)
    counts = LoadCounts(nodes={}, relationships={})
    batch_size = max(1, int(cfg.neo4j_batch_size or 1000))

    try:
        with driver.session(**_session_kwargs(cfg)) as session:
            if cfg.neo4j_wipe:
                logger.warning(
                    "neo4j.wipe=true — deleting ALL nodes and relationships "
                    "in target database before load."
                )
                session.run("MATCH (n) DETACH DELETE n")

            # --- Constraints (idempotent) -------------------------------
            # Uniqueness constraints make MERGE safe + fast on every edition.
            for spec in NODE_SPECS:
                # ``IF NOT EXISTS`` is supported in Community 4.4+ and Enterprise.
                # Wrap in try/except so we still work on older 3.x servers.
                try:
                    session.run(
                        f"CREATE CONSTRAINT IF NOT EXISTS "
                        f"FOR (n:`{spec.label}`) REQUIRE n.id IS UNIQUE"
                    )
                except Exception as exc:  # pragma: no cover - server-version dep
                    logger.info(
                        "Constraint creation skipped for %s (%s); "
                        "MERGE will still work but may be slower.",
                        spec.label, exc,
                    )

            # --- Nodes --------------------------------------------------
            for spec in NODE_SPECS:
                path = src_dir / spec.filename.format(app=cfg.app_name)
                header, rows = _read_csv(path)
                if not rows:
                    counts.nodes[spec.label] = 0
                    continue
                # Map "id:ID(Label)" column -> "id"; copy other prop columns by name.
                payload: List[Dict[str, Any]] = []
                for row in rows:
                    d = _row_to_dict(header, row)
                    item: Dict[str, Any] = {"id": d.get(spec.id_header, "")}
                    for key in spec.prop_headers:
                        if key in d:
                            item[key] = d[key]
                    payload.append(item)
                cypher = _build_node_cypher(spec.label, spec.prop_headers)
                written = 0
                for batch in _batched(payload, batch_size):
                    session.run(cypher, rows=batch)
                    written += len(batch)
                counts.nodes[spec.label] = written
                logger.info("Loaded %d %s node(s) from %s",
                            written, spec.label, path.name)

            # --- Relationships -----------------------------------------
            for rel in REL_SPECS:
                path = src_dir / rel.filename.format(app=cfg.app_name)
                header, rows = _read_csv(path)
                if not rows:
                    counts.relationships[rel.rel_type] = 0
                    continue
                payload = []
                for row in rows:
                    d = _row_to_dict(header, row)
                    payload.append({
                        "start_id": d.get(rel.start_header, ""),
                        "end_id": d.get(rel.end_header, ""),
                    })
                cypher = _build_rel_cypher(rel)
                written = 0
                for batch in _batched(payload, batch_size):
                    session.run(cypher, rows=batch)
                    written += len(batch)
                counts.relationships[rel.rel_type] = written
                logger.info("Loaded %d %s relationship(s) from %s",
                            written, rel.rel_type, path.name)
    finally:
        try:
            driver.close()
        except Exception:  # pragma: no cover - defensive
            pass

    logger.info(
        "Neo4j load complete — nodes=%s relationships=%s",
        counts.nodes, counts.relationships,
    )
    return counts
