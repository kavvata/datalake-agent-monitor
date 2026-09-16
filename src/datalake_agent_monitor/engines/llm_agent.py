"""LLM-powered data audit — spawn *pi* to reason over paginated table data.

This module complements :mod:`standards_engine` (structural rule checks)
with a **data-level** review:

1. Slice a Trino table into pages (``page_size`` rows each).
2. Spawn the ``pi`` coding agent in print mode (``pi -p``), feeding it a
   predefined audit prompt + the page data (TSV).
3. The LLM responds with a strict JSON array of discrepancies.
4. Findings are converted to :class:`Discrepancy` objects
   (``category="llm"``), matching the rest of the audit pipeline.

Requirements
============
- ``pi`` (pi-coding-agent) on the ``PATH`` (override via ``PI_BIN``).
- A working :class:`TrinoClient` connection.

Usage
=====
Python::

    from datalake_agent_monitor.trino_client import TrinoClient
    from datalake_agent_monitor.engines.llm_agent import LLMAgent, PiClient

    client = TrinoClient(); client.connect()
    agent  = LLMAgent(trino=client,
                      pi=PiClient(model="anthropic/claude-sonnet-4-5"),
                      page_size=50, max_pages=5)
    findings = agent.audit_table_data(schema="silver", table="tbl_aluno")

CLI::

    datalake-agent-monitor llm-audit -S silver -T tbl_aluno
        --page-size 50 --max-pages 5
"""

from __future__ import annotations

import json
import logging
import math
import numbers
import os
import shutil
import subprocess
from typing import Any, Callable, Iterator, Optional

import pandas as pd
import yaml

from ..trino_client import TrinoClient
from .standards_engine import Discrepancy, _ident

logger = logging.getLogger(__name__)


# ======================================================================
# Predefined prompt
# ======================================================================
#: Predefined audit prompt. ``{schema}``, ``{table}``, ``{columns}``,
#: ``{standards}``, ``{page}``, ``{max_pages}`` and ``{rows}`` are
#: substituted per page. Override via ``LLMAgent(prompt_template=...)``
#: or the ``LLM_AUDIT_PROMPT`` environment variable.
AUDIT_PROMPT_TEMPLATE = """\
You are a data-quality auditor for a Brazilian-education datalake.
Column semantics follow "Natureza do Dado" naming (first 2 letters).

TABLE: {schema}.{table}

COLUMNS (name: type):
{columns}

NATURE RULES (first term -> allowed types):
{standards}

DATA BELOW: page {page} of at most {max_pages}, TSV format
(first line is the header; the token \\N means SQL NULL).

{rows}

TASK
Review ONLY the rows above and report data-level discrepancies you can
justify from the visible values, such as:
- implausible or invalid values (e.g. impossible dates, codes out of range)
- internal contradictions within the same row (column vs. column)
- format inconsistencies across rows that should follow one pattern
- suspicious exact-or-near duplicates
- values that clearly violate the column's declared nature/type

Do NOT report naming or schema issues. Cite concrete evidence in "reason".

Respond with a JSON array and NOTHING else — no markdown, no commentary:
[
  {{
    "column": "<offending column>",
    "row": "<identifying value(s), e.g. primary key, from the offending row>",
    "reason": "<short, concrete justification>",
    "severity": "warning" | "error"
  }}
]
Return an empty array [] when no discrepancy is found.
"""


# ======================================================================
# pi (pi-coding-agent) subprocess client
# ======================================================================
class PiClient:
    """Spawn the ``pi`` CLI in non-interactive print mode.

    Parameters
    ----------
    pi_binary
        Executable (default: ``$PI_BIN`` or ``"pi"``).
    model
        Optional ``--model`` pattern, e.g. ``"anthropic/claude-sonnet-4-5"``
        (default: ``$PI_MODEL`` or pi's configured default).
    extra_args
        Extra CLI flags forwarded verbatim (e.g. ``("--thinking", "high")``).
    timeout
        Per-call timeout in seconds (default 300).
    """

    #: Flags for a pure-reasoning one-shot: no tools, no extensions, no
    #: session persistence, no project-local untrusted files.
    BASE_FLAGS: tuple[str, ...] = (
        "-p",               # print response and exit
        "--no-session",     # ephemeral
        "--no-tools",       # no tool calls — pure text in / text out
        "--no-extensions",
        "--no-skills",
        "--no-context-files",
        "--no-approve",     # never trust project-local files for this run
    )

    def __init__(
        self,
        pi_binary: Optional[str] = None,
        model: Optional[str] = None,
        extra_args: tuple[str, ...] = (),
        timeout: int = 300,
    ) -> None:
        self.binary  = pi_binary or os.getenv("PI_BIN", "pi")
        self.model   = model   or os.getenv("PI_MODEL") or ""
        self.extra   = tuple(extra_args)
        self.timeout = timeout

    def available(self) -> bool:
        """``True`` if the pi binary is on the PATH."""
        return shutil.which(self.binary) is not None

    def complete(self, prompt: str) -> str:
        """Run one prompt through pi and return the text response.

        Raises
        ------
        RuntimeError
            If pi is missing, exits non-zero, or times out.
        """
        if not self.available():
            raise RuntimeError(
                f"pi binary not found: {self.binary!r} "
                f"(set PI_BIN or install pi-coding-agent)"
            )
        cmd = [self.binary, *self.BASE_FLAGS]
        if self.model:
            cmd += ["--model", self.model]
        if self.extra:
            cmd += list(self.extra)
        cmd += ["--", prompt]

        logger.debug("spawning pi: %s %s…", self.binary, " ".join(cmd[1:5]))
        try:
            proc = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=self.timeout,
            )
        except subprocess.TimeoutExpired as exc:
            raise RuntimeError(f"pi timed out after {self.timeout}s") from exc

        if proc.returncode != 0:
            tail = (proc.stderr or proc.stdout or "").strip()[-500:]
            raise RuntimeError(f"pi exited with {proc.returncode}: {tail}")
        return proc.stdout


# ======================================================================
# LLM audit agent
# ======================================================================
class LLMAgent:
    """Audits table *data* by reasoning with pi over paginated slices.

    Parameters
    ----------
    trino
        A ``TrinoClient`` with connection params already resolved.
    standards_path
        Path to the YAML standards file (catalog + naming rules are reused
        as prompt context).
    pi
        A :class:`PiClient` (default: configured from the environment).
    page_size
        Rows per page sent to the LLM (default 50).
    max_pages
        Cap on pages inspected per table (default 10).
    prompt_template
        Override for :data:`AUDIT_PROMPT_TEMPLATE`
        (default: env ``LLM_AUDIT_PROMPT`` or the built-in prompt).
    """

    MAX_FINDINGS_PER_PAGE = 25

    def __init__(
        self,
        trino: TrinoClient,
        standards_path: str = "standards.yaml",
        pi: Optional[PiClient] = None,
        page_size: int = 50,
        max_pages: int = 10,
        prompt_template: Optional[str] = None,
    ) -> None:
        from pathlib import Path

        self._path = Path(standards_path)
        if not self._path.exists():
            raise FileNotFoundError(f"Standards file not found: {self._path}")
        self._std: dict[str, Any] = yaml.safe_load(self._path.read_text()) or {}

        conn: dict[str, Any] = self._std.get("connection") or {}
        self._catalog: str = (conn.get("catalog") or "").strip() or trino.catalog

        self.trino     = trino
        self.pi        = pi or PiClient()
        self.page_size = max(1, int(page_size))
        self.max_pages = max(1, int(max_pages))
        self.prompt_template = (
            prompt_template
            or os.getenv("LLM_AUDIT_PROMPT")
            or AUDIT_PROMPT_TEMPLATE
        )

    # ------------------------------------------------------------------
    # Main entry point
    # ------------------------------------------------------------------
    def audit_table_data(
        self,
        schema: str,
        table: str,
        page_size: Optional[int] = None,
        max_pages: Optional[int] = None,
        on_page: Optional[Callable[[int, int, list], None]] = None,
    ) -> list[Discrepancy]:
        """Run the LLM data audit on one table and return discrepancies.

        Parameters
        ----------
        on_page
            Optional callback ``(page_no, rows, page_findings)`` for
            progress reporting.
        """
        schema = schema.strip()
        table  = table.strip()
        page_size = page_size or self.page_size
        max_pages = max_pages or self.max_pages

        cols = self._columns(schema, table)
        if not cols:
            return [Discrepancy(
                category="llm", schema=schema, table=table,
                reason="No columns retrievable — cannot run LLM data audit",
                severity="warning",
            )]

        standards_ctx = self._standards_context()
        order_cols    = self._order_columns(schema, table, cols)
        findings: list[Discrepancy] = []

        for page_no, df in self._pages(schema, table, order_cols,
                                       page_size, max_pages):
            prompt = self.prompt_template.format(
                schema=schema,
                table=table,
                columns="\n".join(f"  {c}: {t}" for c, t in cols.items()),
                standards=standards_ctx,
                page=page_no,
                max_pages=max_pages,
                rows=pd.DataFrame(df).to_csv(sep="\t", index=False, na_rep="\\N"),
            )
            try:
                raw = self.pi.complete(prompt)
            except RuntimeError as exc:
                logger.warning("page %d failed: %s", page_no, exc)
                findings.append(Discrepancy(
                    category="llm", schema=schema, table=table,
                    reason=f"LLM review of page {page_no} could not be run: {str(exc)[:200]}",
                    severity="warning",
                ))
                continue

            page_findings, err = self._parse_findings(raw, schema, table)
            if err:
                findings.append(Discrepancy(
                    category="llm", schema=schema, table=table,
                    reason=f"LLM response on page {page_no} was unusable: {err}",
                    severity="warning",
                ))
            findings += page_findings

            if on_page:
                on_page(page_no, len(df), page_findings)

        return findings

    # ------------------------------------------------------------------
    # Prompt context from standards.yaml
    # ------------------------------------------------------------------
    def _standards_context(self) -> str:
        np_ = ((self._std.get("naming") or {}).get("column") or {}).get("nature_prefix") or {}
        allowed: list[str] = np_.get("allowed") or []
        dtypes: dict[str, Any] = np_.get("dtypes") or {}
        lines = [f"  {n:>2}: {', '.join(sorted(map(str, v)) or 'free')}"
                 for n, v in sorted(dtypes.items())]
        if not lines:
            lines = ["  (no nature→type mapping declared)"]
        return "allowed natures: " + ", ".join(allowed) + "\n" + "\n".join(lines)

    # ------------------------------------------------------------------
    # Pagination
    # ------------------------------------------------------------------
    def _order_columns(self, schema: str, table: str, cols: dict) -> list[str]:
        """Prefer the table's declared primary key for a stable walk;
        otherwise fall back to the first physical column."""
        for sch in (self._std.get("schemas") or []):
            if (sch.get("name") or "").strip() != schema:
                continue
            for t in (sch.get("tables") or []):
                if (t.get("name") or "").strip() != table:
                    continue
                pk = list(t.get("primary_key") or [])[:4]
                return [_ident(c) for c in pk] if pk else [_ident(next(iter(cols)))]
        return [_ident(next(iter(cols)))]

    def _pages(
        self,
        schema: str,
        table:  str,
        order_cols: list[str],
        page_size: int,
        max_pages: int,
    ) -> Iterator[tuple[int, pd.DataFrame]]:
        """Yield ``(page_no, DataFrame)`` — max *max_pages* pages.

        Trino has no ``OFFSET``, so:
        - a key column is present  → cursor pagination
          (``WHERE (k…k) > (last…) ORDER BY … LIMIT n``);
        - otherwise → ``ROW_NUMBER()`` window slicing, ordered by the
          first available column.
        """
        full     = f"{_ident(self._catalog)}.{_ident(schema)}.{_ident(table)}"
        order_sql = ", ".join(order_cols)
        last: list[Any] = []

        for page_no in range(1, max_pages + 1):
            if len(order_cols) == 1 and last:
                where = f"WHERE {order_sql} > {_sql_literal(last[0])} "
            elif len(order_cols) > 1 and last:
                where = (f"WHERE ({order_sql}) > ({', '.join(_sql_literal(v) for v in last)}) ")
            else:
                where = ""

            if len(order_cols) == 1:
                sql = f"SELECT * FROM {full} {where}ORDER BY {order_sql} LIMIT {page_size}"
            else:
                s, e = (page_no - 1) * page_size + 1, page_no * page_size
                sql = (
                    f"SELECT * FROM (SELECT t.*, ROW_NUMBER() OVER "
                    f"(ORDER BY {order_sql}) AS __rn FROM {full} t) p "
                    f"WHERE p.__rn BETWEEN {s} AND {e}"
                )

            logger.debug("page %d SQL: %s", page_no, sql)
            df = self.trino.run_query(sql)
            if df.empty:
                return
            yield page_no, df

            # cursor = order-column values on the last row of this page
            last = [df.iloc[-1][c] for c in order_cols]

            if len(df) < page_size:
                return

    # ------------------------------------------------------------------
    # LLM response parsing
    # ------------------------------------------------------------------
    @staticmethod
    def _parse_findings(raw: str, schema: str, table: str) -> tuple[list[Discrepancy], str | None]:
        """Extract the JSON array from the model output
        (tolerates code fences / surrounding text)."""
        text = (raw or "").strip()
        if not text:
            return [], "empty response"
        start, end = text.find("["), text.rfind("]")
        if start == -1 or end <= start:
            return [], f"no JSON array found in response: {text[:120]!r}"
        try:
            data = json.loads(text[start:end + 1])
        except json.JSONDecodeError as exc:
            return [], f"invalid JSON: {exc}"
        if not isinstance(data, list):
            return [], "JSON root is not an array"

        out: list[Discrepancy] = []
        for item in data[: LLMAgent.MAX_FINDINGS_PER_PAGE]:
            if not isinstance(item, dict):
                continue
            sev = str(item.get("severity", "warning")).lower()
            out.append(Discrepancy(
                category="llm",
                schema=schema,
                table=table,
                column=str(item.get("column") or ""),
                row=str(item.get("row") or ""),
                reason=str(item.get("reason") or "no reason provided"),
                severity="error" if sev == "error" else "warning",
            ))
        return out, None

    # ------------------------------------------------------------------
    # Trino helpers
    # ------------------------------------------------------------------
    def _columns(self, schema: str, table: str) -> dict[str, str]:
        try:
            key = f"{schema}.{table}"
            df = self.trino.run_query(
                f"SELECT column_name, data_type "
                f"FROM {_ident(self._catalog)}.information_schema.columns "
                f"WHERE table_schema = '{_ident(schema)}' "
                f"  AND table_name   = '{_ident(table)}' "
                f"ORDER BY ordinal_position"
            )
            return dict(zip(df["column_name"].astype(str), df["data_type"].astype(str)))
        except Exception as exc:
            logger.warning("columns query failed for %s.%s: %s", schema, table, exc)
            return {}


def _sql_literal(value: Any) -> str:
    """Render a Python/numpy value as a Trino SQL literal (cursor pagination)."""
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, numbers.Number):
        # unwrap numpy scalars (np.int64 does *not* subclass Python int)
        v = value.item() if hasattr(value, "item") else value
        if isinstance(v, float) and math.isnan(v):
            return "NULL"
        return str(v)
    return "'" + str(value).replace("'", "''") + "'"
