"""Console output — render discrepancies and operational messages.

``ConsoleReporter`` uses ``rich`` for terminal rendering.
Two formats are supported:

* ``fmt="table"`` (default) — pretty rich tables and colour-coded lines
* ``fmt="json"``            — one JSON object per call, stdout-safe

The reporter is deliberately decoupled from the engine: the agent
simply calls ``reporter.report()`` and ``reporter.render_discrepancies()``;
a different sink (file, webhook, Slack) is a trivial swap-in.
"""

from __future__ import annotations

import json
from typing import TYPE_CHECKING, Any, Optional

from rich import box
from rich.console import Console
from rich.table import Table

if TYPE_CHECKING:
    from ..engines.standards_engine import Discrepancy

# ── style maps ──────────────────────────────────────────────────────────────
_SEV:  dict[str, str] = {
    "info":    "cyan",
    "ok":      "green",
    "alert":   "yellow",
    "warning": "yellow",
    "error":   "red",
}
_ICON: dict[str, str] = {
    "ok":      "✓",
    "info":    "ℹ",
    "warning": "⚠",
    "alert":   "⚠",
    "error":   "✗",
}


def _c(text: str, sev: str) -> str:
    return f"[{_SEV.get(sev, 'white')}]    {text}[/{_SEV.get(sev, 'white')}]"


# ======================================================================
class ConsoleReporter:
    """
    Parameters
    ----------
    fmt
        ``"table"`` — rich pretty output (default).
        ``"json"``  — JSON lines (one object per emit call).
    title
        Banner label.
    """

    def __init__(
        self,
        fmt:   str          = "table",
        title: Optional[str] = None,
    ) -> None:
        self.fmt   = fmt
        self.title = title or "datalake-agent-monitor"
        self._con  = Console()

    # ------------------------------------------------------------------
    # operational status
    # ------------------------------------------------------------------
    def report(self, msg: str, *, severity: str = "info") -> None:
        """Emit a short status line (phase start, warnings, etc.)."""
        if self.fmt == "json":
            self._emit({"sev": severity, "msg": msg})
            return
        self._con.print(_c(msg, severity))

    # ------------------------------------------------------------------
    # discrepancy table — the primary render call
    # ------------------------------------------------------------------
    def render_discrepancies(self, discrepancies: list["Discrepancy"]) -> None:
        """Render the full discrepancy list as a rich table."""
        if self.fmt == "json":
            self._emit({
                "n":   len(discrepancies),
                "items": [d.to_dict() for d in discrepancies],
            })
            return

        if not discrepancies:
            self._con.print()
            self._con.print("[bold green]  ✓  No discrepancies found[/bold green]")
            self._con.print()
            return

        n_err  = sum(1 for d in discrepancies if d.severity == "error")
        n_warn = sum(1 for d in discrepancies if d.severity == "warning")

        t = Table(
            title=f"Discrepancies  ·  {len(discrepancies)} total  "
                  f"({n_err} error(s), {n_warn} warning(s))",
            box=box.SIMPLE_HEAVY,
            title_justify="left",
            border_style="cyan",
            pad_edge=False,
        )
        t.add_column("#",      style="dim",         justify="right", no_wrap=True)
        t.add_column("Cat.",   style="bold cyan",   no_wrap=True,    max_width=8)
        t.add_column("Schema", style="bold",        no_wrap=True)
        t.add_column("Table",  no_wrap=True)
        t.add_column("Column", style="magenta",     no_wrap=True)
        t.add_column("Row",    style="dim")
        t.add_column("Reason")
        t.add_column("Sev.",   style="bold",        no_wrap=True,    max_width=9)

        for i, d in enumerate(discrepancies, 1):
            sev_col = "red" if d.severity == "error" else "yellow"
            t.add_row(
                str(i),
                d.category,
                d.schema or "—",
                d.table  or "—",
                d.column or "—",
                d.row    or "—",
                d.reason,
                f"[{sev_col}]{_ICON.get(d.severity, '·')} {d.severity}[/{sev_col}]",
            )

        self._con.print()
        self._con.print(t)
        self._con.print()

    # ------------------------------------------------------------------
    def _emit(self, obj: dict[str, Any]) -> None:
        self._con.print(json.dumps(obj, default=str))
