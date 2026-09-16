"""Data discrepancy audit engine.

Compares the *actual* state of a Trino catalog (discovered via
``information_schema``) against the standards declared in a YAML file
(default: ``standards.yaml``) and emits structured
:class:`Discrepancy` objects.

Audit phases
------------
1. **Naming**   — table & column names vs. ``naming`` rules in the YAML
2. **Schema**   — declared schema exists in the catalog
3. **Table**    — declared table exists in the schema
4. **Column**   — declared columns exist; type is correct; no undeclared extras
5. **Row/PK**   — no duplicate primary-key values
6. **Row/NULL** — no NULL values in declared non-nullable columns

Pi-loop contract
----------------
Goal    → ``agent.audit()``  — one-shot
Observe → :class:`Discrepancy` list returned (or emitted to the reporter)
Stop    → ``agent.stop()``   — checked before each phase
"""

from __future__ import annotations

import logging
import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import TYPE_CHECKING, Any, Optional

import pandas as pd
import yaml

from ..trino_client import TrinoClient

if TYPE_CHECKING:
    from ..reporters.console import ConsoleReporter

logger = logging.getLogger(__name__)


# ======================================================================
# Data model
# ======================================================================
@dataclass
class Discrepancy:
    """A single detected data discrepancy.

    The core log fields the user needs are:
        ``schema``, ``table``, ``row``, ``reason``

    Qualifier fields:
        ``category`` — what type of discrepancy (naming / schema / table / column / row)
        ``column``   — which column is involved (for column-level findings)
        ``severity`` — ``"warning"`` or ``"error"``
    """

    category:  str   # "naming" | "schema" | "table" | "column" | "row"
    schema:    str   # affected schema ("" if N/A)
    table:     str = ""  # affected table  ("" if N/A)
    column:    str = ""  # affected column ("" if N/A)
    row:       str = ""  # offending row value, e.g. PK value ("" if N/A)
    reason:    str = ""  # human-readable explanation
    severity:  str = "warning"   # "warning" | "error"
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat(timespec="seconds")
    )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    def to_row(self) -> dict[str, str]:
        """Flat row for CSV output (no timestamp)."""
        return {
            "category": self.category,
            "schema":   self.schema,
            "table":    self.table,
            "column":   self.column,
            "row":      self.row,
            "reason":   self.reason,
            "severity": self.severity,
        }


# ======================================================================
# helpers
# ======================================================================
_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)*$")


def _ident(name: str) -> str:
    """Validate a SQL identifier (blocks injection via YAML values)."""
    if not _IDENT_RE.match(name):
        raise ValueError(f"Refusing to use invalid SQL identifier in query: {name!r}")
    return name


def _validate_name(name: str, rules: dict[str, Any]) -> list[str]:
    """Return a list of violation reasons for *name* under *rules* (empty = OK)."""
    if not isinstance(name, str):
        return []
    reasons: list[str] = []
    if rules.get("lowercase_only") and name != name.lower():
        reasons.append("contains uppercase characters")
    if rules.get("no_spaces") and " " in name:
        reasons.append("contains whitespace")
    max_len = rules.get("max_length")
    if max_len is not None and len(name) > int(max_len):
        reasons.append(f"exceeds max length {max_len} (is {len(name)} chars)")
    # str() guards against YAML scalars that are not strings
    # (e.g. unquoted `null` → None, `yes` → True, bare ints).
    blocklist = {str(w).lower().strip() for w in (rules.get("reserved_blocklist") or []) if w is not None}
    if name.lower() in blocklist:
        reasons.append("is a reserved/forbidden identifier")
    return reasons


def _base_type(sql_type: str) -> str:
    """Strip length/precision: ``VARCHAR(255)`` → ``VARCHAR``, ``DECIMAL(18,2)`` → ``DECIMAL``."""
    return sql_type.strip().upper().split("(")[0].strip()


# ======================================================================
# Engine
# ======================================================================
class LLMAgent:
    """Data discrepancy audit agent.

    Parameters
    ----------
    trino
        A ``TrinoClient`` with connection params already resolved.
    standards_path
        Path to the YAML standards file.
    reporter
        Optional object with ``report()`` and ``render_discrepancies()``
        (``ConsoleReporter`` is the default implementation).
    """

    MAX_DUP_SAMPLES = 20   # cap on duplicate rows reported per table

    # ------------------------------------------------------------------
    def __init__(
        self,
        trino: TrinoClient,
        standards_path: str | Path = "standards.yaml",
        reporter: Optional["ConsoleReporter"] = None,
    ) -> None:
        self.trino    = trino
        self.reporter = reporter
        self._path    = Path(standards_path)

        if not self._path.exists():
            raise FileNotFoundError(f"Standards file not found: {self._path}")

        self._std:    dict[str, Any] = yaml.safe_load(self._path.read_text()) or {}
        conn:         dict[str, Any] = self._std.get("connection") or {}
        # Use YAML catalog, fall back to the TrinoClient's default
        self._catalog: str = (conn.get("catalog") or "").strip() or trino.catalog

        self._stop_requested = False

        # Caches — avoid redundant Trino round-trips
        self._schema_exists_cache: dict[str, bool]            = {}
        self._tables_cache:        dict[str, list[str]]       = {}
        self._cols_cache:          dict[str, dict[str, str]]  = {}

        self._discrepancies: list[Discrepancy] = []

        logger.debug(
            "LLMAgent ready: catalog=%s  standards=%s  "
            "declared_schemas=%d",
            self._catalog,
            self._path,
            len(self._std.get("schemas") or []),
        )

    # ------------------------------------------------------------------
    # Operator controls
    # ------------------------------------------------------------------
    def stop(self) -> None:
        """Request the audit to stop before the next phase (idempotent)."""
        if not self._stop_requested:
            logger.info("stop() requested — audit will terminate before next phase")
            self._stop_requested = True

    @property
    def is_stopped(self) -> bool:
        return self._stop_requested

    @property
    def discrepancies(self) -> list[Discrepancy]:
        return list(self._discrepancies)

    # ------------------------------------------------------------------
    # Main entry point
    # ------------------------------------------------------------------
    def audit(
        self,
        schema: Optional[str] = None,
        table:  Optional[str] = None,
    ) -> list[Discrepancy]:
        """
        Run all applicable checks and return the sorted discrepancy list.

        Parameters
        ----------
        schema
            Restrict audit to this schema (``None`` = all declared schemas).
        table
            Restrict to this table (only effective when *schema* is given).
            ``None`` = all tables in scope.
        """
        self._discrepancies = []
        d = self._discrepancies
        scoped = self._scope_schemas(schema)

        # ── fail-fast connectivity check ───────────────────────────────────
        try:
            self.trino.run_query("SELECT 1 AS __ping")
        except Exception as exc:
            raise ConnectionError(
                f"Cannot reach Trino coordinator at {self.trino.host}:{self.trino.port}"
            ) from exc

        self._info(f"Auditing catalog '{self._catalog}' — {len(scoped)} schema(s) in scope")

        # ── Phase 1: naming ────────────────────────────────────────────────
        if not self._stop_requested:
            self._info("Phase 1 — naming conventions")
            d += self._audit_naming(scoped)

        # ── Phases 2–6: per schema / table ─────────────────────────────────
        for idx, sch in enumerate(scoped, 1):
            if self._stop_requested:
                break

            sname = (sch.get("name") or "").strip()
            if not sname:
                continue

            self._info(f"Schema [{idx}/{len(scoped)}]  {sname}")

            # Phase 2: schema exists
            if not self._schema_exists(sname):
                d.append(Discrepancy(
                    category="schema",
                    schema=sname,
                    reason=f"Schema '{sname}' not found in catalog '{self._catalog}'",
                    severity="error",
                ))
                continue   # can't audit tables if schema is missing

            # Phases 3–6: per-table
            for tbl in (sch.get("tables") or []):
                if self._stop_requested:
                    break

                tname = (tbl.get("name") or "").strip()
                if not tname:
                    continue
                if table is not None and tname != table:
                    continue

                self._info(f"  Table  {sname}.{tname}")
                d += self._audit_table(sname, tbl)

        # ── Sort: errors first, then schema → table → column ───────────────
        d.sort(key=lambda x: (
            0 if x.severity == "error" else 1,
            x.schema, x.table, x.column,
        ))

        if self.reporter:
            self.reporter.render_discrepancies(d)

        n_err  = sum(1 for x in d if x.severity == "error")
        n_warn = sum(1 for x in d if x.severity == "warning")
        self._info(
            f"Audit complete — {len(d)} discrepancy(ies): "
            f"{n_err} error(s), {n_warn} warning(s)"
        )
        return d

    # ------------------------------------------------------------------
    # Phase 1 — naming rules
    # ------------------------------------------------------------------
    def _audit_naming(self, scoped_schemas: list[dict]) -> list[Discrepancy]:
        d: list[Discrepancy] = []
        naming    = self._std.get("naming") or {}
        tbl_rules = naming.get("table") or {}
        col_rules = naming.get("column") or {}

        for sch in scoped_schemas:
            sname = (sch.get("name") or "").strip()
            if not sname:
                continue

            # 1a. Table names — audit ALL tables in schema (not just declared)
            if tbl_rules:
                for tname in self._tables(sname):
                    for reason in _validate_name(tname, tbl_rules):
                        d.append(Discrepancy(
                            category="naming", schema=sname, table=tname,
                            reason=f"Table name '{tname}' — {reason}",
                            severity="warning",
                        ))

            # 1b. Column names — only in declared tables (avoids full scan)
            if col_rules:
                for tbl in (sch.get("tables") or []):
                    tname = (tbl.get("name") or "").strip()
                    if not tname:
                        continue
                    for cname in self._columns(sname, tname):
                        for reason in _validate_name(cname, col_rules):
                            d.append(Discrepancy(
                                category="naming", schema=sname, table=tname,
                                column=cname,
                                reason=f"Column name '{cname}' — {reason}",
                                severity="warning",
                            ))

        return d

    # ------------------------------------------------------------------
    # Phase 3 — per-table structural checks
    # ------------------------------------------------------------------
    def _audit_table(self, schema: str, tbl: dict) -> list[Discrepancy]:
        d: list[Discrepancy] = []
        tname = (tbl.get("name") or "").strip()

        # Phase 3: table exists?
        if not self._table_exists(schema, tname):
            d.append(Discrepancy(
                category="table", schema=schema, table=tname,
                reason=f"Table '{schema}.{tname}' not found in catalog '{self._catalog}'",
                severity="error",
            ))
            return d

        actual_cols = self._columns(schema, tname)   # {col_name: data_type}
        expected    = tbl.get("expected_columns") or {}

        if not actual_cols:
            d.append(Discrepancy(
                category="column", schema=schema, table=tname,
                reason=f"No columns retrievable for '{schema}.{tname}' "
                       f"(view with restricted metadata, or permissions issue)",
                severity="warning",
            ))
            return d

        exp_keys  = set(expected.keys())
        act_keys  = set(actual_cols.keys())

        # Phase 4a: declared columns missing from the table
        for cname in sorted(exp_keys - act_keys):
            d.append(Discrepancy(
                category="column", schema=schema, table=tname, column=cname,
                reason=f"Declared column '{cname}' is missing "
                       f"(expected type: {expected[cname]})",
                severity="error",
            ))

        # Phase 4b: type mismatch on columns that exist
        for cname in sorted(exp_keys & act_keys):
            exp_base = _base_type(str(expected[cname]))
            act_base = _base_type(actual_cols[cname])
            if exp_base != act_base:
                d.append(Discrepancy(
                    category="column", schema=schema, table=tname, column=cname,
                    reason=f"Type mismatch on '{cname}': "
                           f"actual={actual_cols[cname]}, expected={exp_base}",
                    severity="warning",
                ))

        # Phase 4c: undeclared columns present in the table
        for cname in sorted(act_keys - exp_keys):
            d.append(Discrepancy(
                category="column", schema=schema, table=tname, column=cname,
                reason=f"Column '{cname}' not declared in standards "
                       f"(actual type: {actual_cols[cname]})",
                severity="warning",
            ))

        # Phase 5: duplicate primary keys
        pk = tbl.get("primary_key") or []
        if pk and not self._stop_requested:
            d += self._audit_duplicates(schema, tname, pk)

        # Phase 6: NULLs in non-nullable columns
        nn = tbl.get("not_null") or []
        if nn and not self._stop_requested:
            d += self._audit_nulls(schema, tname, nn)

        return d

    # ------------------------------------------------------------------
    # Phase 5 — duplicate primary keys
    # ------------------------------------------------------------------
    def _audit_duplicates(self, schema: str, table: str, pk: list[str]) -> list[Discrepancy]:
        d: list[Discrepancy] = []
        full  = f"{_ident(self._catalog)}.{_ident(schema)}.{_ident(table)}"
        pk_sql = ",".join(_ident(c) for c in pk)
        pk_label = ",".join(pk)

        try:
            df = self.trino.run_query(
                f"SELECT {pk_sql}, COUNT(*) AS __cnt "
                f"FROM {full} "
                f"GROUP BY {pk_sql} "
                f"HAVING COUNT(*) > 1 "
                f"LIMIT {self.MAX_DUP_SAMPLES}"
            )
        except Exception as exc:
            logger.warning("duplicate check failed for %s.%s: %s", schema, table, exc)
            d.append(Discrepancy(
                category="row", schema=schema, table=table, column=pk_label,
                reason=f"Duplicate-PK check could not be executed: {str(exc)[:200]}",
                severity="warning",
            ))
            return d

        for _, row in df.iterrows():
            # Build a readable row value from the PK columns
            row_val = " | ".join(
                str(row[c]) for c in pk if c in row.index
            )
            cnt = int(row["__cnt"])
            d.append(Discrepancy(
                category="row", schema=schema, table=table,
                column=pk_label,
                row=row_val,
                reason=f"Duplicate PK value — appears {cnt} times",
                severity="error",
            ))
        return d

    # ------------------------------------------------------------------
    # Phase 6 — NULLs in non-nullable columns
    # ------------------------------------------------------------------
    def _audit_nulls(self, schema: str, table: str, not_null: list[str]) -> list[Discrepancy]:
        d: list[Discrepancy] = []
        full = f"{_ident(self._catalog)}.{_ident(schema)}.{_ident(table)}"

        for raw_col in not_null:
            col = _ident(raw_col)
            try:
                df = self.trino.run_query(
                    f"SELECT COUNT(*) AS __null_count "
                    f"FROM {full} "
                    f"WHERE {col} IS NULL"
                )
                n_nulls = int(df.iloc[0]["__null_count"])
            except Exception as exc:
                logger.debug("null check failed for %s.%s.%s: %s", schema, table, col, exc)
                continue

            if n_nulls > 0:
                d.append(Discrepancy(
                    category="row", schema=schema, table=table,
                    column=col,
                    reason=f"{n_nulls:,} row(s) with NULL in non-nullable column '{col}'",
                    severity="error",
                ))
        return d

    # ------------------------------------------------------------------
    # Trino discovery (with local caching)
    # ------------------------------------------------------------------
    def _schema_exists(self, name: str) -> bool:
        if name in self._schema_exists_cache:
            return self._schema_exists_cache[name]
        try:
            df = self.trino.run_query(
                f"SELECT schema_name "
                f"FROM {_ident(self._catalog)}.information_schema.schemata "
                f"WHERE schema_name = '{_ident(name)}'"
            )
            result = len(df) > 0
        except Exception as exc:
            logger.warning("schema_exists failed for %r: %s", name, exc)
            result = False
        self._schema_exists_cache[name] = result
        return result

    def _tables(self, schema: str) -> list[str]:
        if schema not in self._tables_cache:
            try:
                df = self.trino.run_query(
                    f"SELECT table_name "
                    f"FROM {_ident(self._catalog)}.information_schema.tables "
                    f"WHERE table_schema = '{_ident(schema)}' "
                    f"ORDER BY table_name"
                )
                self._tables_cache[schema] = df["table_name"].tolist()
            except Exception as exc:
                logger.warning("tables query failed for %r: %s", schema, exc)
                self._tables_cache[schema] = []
        return self._tables_cache[schema]

    def _table_exists(self, schema: str, table: str) -> bool:
        return table in self._tables(schema)

    def _columns(self, schema: str, table: str) -> dict[str, str]:
        key = f"{schema}.{table}"
        if key not in self._cols_cache:
            try:
                df = self.trino.run_query(
                    f"SELECT column_name, data_type "
                    f"FROM {_ident(self._catalog)}.information_schema.columns "
                    f"WHERE table_schema = '{_ident(schema)}' "
                    f"  AND table_name   = '{_ident(table)}' "
                    f"ORDER BY ordinal_position"
                )
                self._cols_cache[key] = dict(
                    zip(df["column_name"].astype(str), df["data_type"].astype(str))
                )
            except Exception as exc:
                logger.warning("columns query failed for %s: %s", key, exc)
                self._cols_cache[key] = {}
        return self._cols_cache[key]

    # ------------------------------------------------------------------
    # Scope & info helpers
    # ------------------------------------------------------------------
    def _scope_schemas(self, schema: Optional[str]) -> list[dict]:
        all_schemas: list[dict] = self._std.get("schemas") or []
        if not schema:
            return list(all_schemas)
        return [s for s in all_schemas if (s.get("name") or "").strip() == schema]

    def _info(self, msg: str) -> None:
        logger.info(msg)
        if self.reporter and hasattr(self.reporter, "report"):
            self.reporter.report(msg, severity="info")
