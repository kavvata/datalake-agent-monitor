"""CLI entry point — Typer app.

Commands:
    monitor audit    — run standards compliance audit
    monitor status   — show Trino connection + catalog overview
    monitor query    — ad-hoc Trino query
    monitor version  — print version
"""

from __future__ import annotations

import logging
import os
import sys
from pathlib import Path
from typing import Optional

import typer

from . import __version__
from .trino_client import TrinoClient
from .engines.standards_engine import Discrepancy, StandardsAgent
from .reporters.console import ConsoleReporter


# ── .env loader (zero dependency) ──────────────────────────────────────────
def _load_dotenv(path: str | Path = ".env") -> None:
    p = Path(path)
    if not p.exists():
        return
    for line in p.read_text().splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        k, _, v = line.partition("=")
        k, v = k.strip(), v.strip().strip('"').strip("'")
        if k and k not in os.environ:
            os.environ[k] = v

_load_dotenv()


app = typer.Typer(
    name="monitor",
    help="Datalake discrepancy monitor — validates schemas, tables, and rows "
         "against standards.yaml.",
    add_completion=False,
)


def _make_client() -> TrinoClient:
    """Create a TrinoClient and force the connection open (fail-fast)."""
    c = TrinoClient()
    c.connect()
    return c


def _make_reporter(json_mode: bool) -> ConsoleReporter:
    return ConsoleReporter(fmt="json" if json_mode else "table")


# ────────────────────────────────────────────────────────────────────────────
# audit — main command
# ────────────────────────────────────────────────────────────────────────────
@app.command()
def audit(
    standards: str = typer.Option(
        "standards.yaml", "--standards", "-s",
        help="Path to standards YAML file",
    ),
    schema:    Optional[str] = typer.Option(
        None, "--schema", "-S",
        help="Audit only this schema (e.g. 'raw')",
    ),
    table:     Optional[str] = typer.Option(
        None, "--table", "-T",
        help="Audit only this table (e.g. 'customers')",
    ),
    json_mode: bool = typer.Option(
        False, "--json",
        help="Emit JSON lines instead of rich tables",
    ),
    verbose:   bool = typer.Option(
        False, "--verbose", "-v",
        help="Enable debug logging",
    ),
) -> None:
    """Run the full data discrepancy audit and print results.

    Exit codes:
      0 — no discrepancies
      1 — warnings only
      2 — one or more errors
    """
    if verbose:
        logging.basicConfig(level=logging.DEBUG)
    else:
        logging.basicConfig(level=logging.WARNING)

    reporter = _make_reporter(json_mode)
    client:  TrinoClient | None = None

    try:
        client  = _make_client()
        agent   = StandardsAgent(trino=client, standards_path=standards, reporter=reporter)
        results = agent.audit(schema=schema, table=table)
    except Exception as exc:
        if json_mode:
            reporter.report(str(exc), severity="error")
        else:
            typer.secho(f"✗ {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(2)
    finally:
        if client is not None:
            client.close()

    n_err  = sum(1 for d in results if d.severity == "error")
    n_warn = sum(1 for d in results if d.severity == "warning")

    if n_err  > 0:
        raise typer.Exit(2)
    elif n_warn > 0:
        raise typer.Exit(1)


# ────────────────────────────────────────────────────────────────────────────
# status — quick connectivity + catalog summary
# ────────────────────────────────────────────────────────────────────────────
@app.command()
def status(
    verbose: bool = typer.Option(False, "--verbose", "-v", help="Debug logging"),
) -> None:
    """Check Trino connectivity and show catalog/schema overview."""
    if verbose:
        logging.basicConfig(level=logging.DEBUG)
    else:
        logging.basicConfig(level=logging.WARNING)

    ty = typer.colors
    client = None
    try:
        client = _make_client()
        typer.secho(f"  ✓  Trino  {client.host}:{client.port}", fg=ty.GREEN)
        typer.secho(
            f"       catalog={client.catalog}  schema={client.schema}  user={client.user}",
            fg=ty.WHITE,
        )

        df = client.run_query(
            f"SELECT table_schema, COUNT(*) AS table_count "
            f"FROM {client.catalog}.information_schema.tables "
            f"GROUP BY table_schema ORDER BY table_schema LIMIT 50"
        )

        typer.secho(
            f"  ✓  {len(df)} schema(s), {df['table_count'].sum():,} total tables",
            fg=ty.GREEN,
        )
        typer.secho("       schema                       tables", fg=ty.CYAN)
        for _, row in df.iterrows():
            typer.secho(
                f"       {row['table_schema']:<28} {row['table_count']:>6,}",
                fg=ty.WHITE,
            )

    except Exception as exc:
        typer.secho(f"  ✗  {exc}", fg=ty.RED, err=True)
        raise typer.Exit(1)
    finally:
        if client is not None:
            client.close()


# ────────────────────────────────────────────────────────────────────────────
# query — ad-hoc Trino query
# ────────────────────────────────────────────────────────────────────────────
@app.command()
def query(
    sql:     str = typer.Argument(..., help="SQL to execute"),
    limit:   int = typer.Option(50, "--limit", "-l", help="Max rows (0 = unlimited)"),
    verbose: bool = typer.Option(False, "--verbose", "-v"),
) -> None:
    """Execute an ad-hoc Trino query and print results."""
    if verbose:
        logging.basicConfig(level=logging.DEBUG)
    else:
        logging.basicConfig(level=logging.WARNING)

    client = None
    try:
        client = _make_client()
        df = client.run_query(sql)
        if limit > 0:
            df = df.head(limit)
    except Exception as exc:
        typer.secho(f"✗ {exc}", fg=typer.colors.RED, err=True)
        raise typer.Exit(1)
    finally:
        if client is not None:
            client.close()

    import pandas as pd

    print("\n  columns:  " + "  ".join(str(c) for c in df.columns))
    print()
    with pd.option_context("display.max_columns", None, "display.width", None,
                           "display.max_rows", max(len(df), 5)):
        print(df.to_string(index=False))
    print(f"\n  {len(df)} row(s)")


# ────────────────────────────────────────────────────────────────────────────
# version
# ────────────────────────────────────────────────────────────────────────────
@app.command()
def version() -> None:
    """Print the monitor version."""
    typer.echo(f"datalake-agent-monitor {__version__}")
