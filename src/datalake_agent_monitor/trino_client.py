"""Trino connection wrapper with env-driven configuration.

All connection parameters are read from ``TRINO_*`` environment variables
(see ``env.example``) unless explicitly overridden via constructor arguments.

Usage::

    from datalake_agent_monitor.trino_client import TrinoClient

    client = TrinoClient()
    df = client.run_query("SELECT 1 AS x")
    client.close()

Or as a context manager::

    with TrinoClient() as client:
        df = client.run_query("SELECT 1 AS x")
"""

from __future__ import annotations

import logging
import os
from typing import Any, Optional

import pandas as pd
import trino
from trino.auth import BasicAuthentication

logger = logging.getLogger(__name__)

# Fallback values — always used *before* consulting the environment
# so that a partially-configured env doesn't accidentally pick up a
# stale system value.
_DEFAULTS: dict[str, str] = {
    "TRINO_HOST": "localhost",
    "TRINO_PORT": "8080",
    "TRINO_USER": "admin",
    "TRINO_CATALOG": "system",
    "TRINO_SCHEMA": "runtime",
}


class TrinoClient:
    """Thin, composable wrapper around ``trino.dbapi``.

    Parameters
    ----------
    host, port, user, catalog, schema
        Explicit connection settings.  When omitted, the corresponding
        ``TRINO_*`` environment variable is used.
    **kwargs
        Extra keyword arguments forwarded verbatim to
        ``trino.dbapi.connect`` (e.g. ``http_scheme``, ``auth``, …).
    """

    REQUIRED: tuple[str, ...] = ("TRINO_HOST", "TRINO_PORT")

    def __init__(
        self,
        host:     Optional[str] = None,
        port:     Optional[int] = None,
        user:     Optional[str] = None,
        password: Optional[str] = None,
        catalog:  Optional[str] = None,
        schema:   Optional[str] = None,
        **kwargs: Any,
    ) -> None:
        self.host:     str  = host     or os.getenv("TRINO_HOST",     _DEFAULTS["TRINO_HOST"])
        self.port:     int  = int(port or os.getenv("TRINO_PORT",    _DEFAULTS["TRINO_PORT"]))
        self.user:     str  = user     or os.getenv("TRINO_USER",     _DEFAULTS["TRINO_USER"])
        self.password: str  = password or os.getenv("TRINO_PASSWORD", "") or ""
        self.catalog:  str  = catalog  or os.getenv("TRINO_CATALOG",  _DEFAULTS["TRINO_CATALOG"])
        self.schema:   str  = schema   or os.getenv("TRINO_SCHEMA",   _DEFAULTS["TRINO_SCHEMA"])
        self._extra = kwargs

        self._conn: Optional[trino.dbapi.Connection] = None

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------
    @property
    def conn(self) -> trino.dbapi.Connection:
        """Lazily open and return the underlying DB-API connection."""
        if self._conn is None:
            logger.debug(
                "Opening Trino connection: user=%s  %s:%d  %s.%s",
                self.user, self.host, self.port, self.catalog, self.schema,
            )
            kwargs: dict[str, Any] = {
                "host":    self.host,
                "port":    self.port,
                "user":    self.user,
                "catalog": self.catalog,
                "schema":  self.schema,
                **self._extra,
            }
            if self.password:
                kwargs["auth"] = BasicAuthentication(self.user, self.password)
            self._conn = trino.dbapi.connect(**kwargs)
        return self._conn

    def connect(self) -> trino.dbapi.Connection:
        """Force the lazy connection open now (fail-fast)."""
        return self.conn

    def close(self) -> None:
        if self._conn is not None:
            try:
                self._conn.close()
                logger.debug("Trino connection closed")
            except Exception:
                logger.debug("Error closing Trino connection", exc_info=True)
            finally:
                self._conn = None

    # ------------------------------------------------------------------
    # Query execution
    # ------------------------------------------------------------------
    def run_query(self, sql: str) -> pd.DataFrame:
        """Execute *sql* and return the result set as a DataFrame.

        Raises
        ------
        Exception
            Re-raised from the Trino driver on query failure.
        """
        cursor = self.conn.cursor()
        cursor.execute(sql)
        rows = cursor.fetchall()
        cols = [d[0] for d in cursor.description] if cursor.description else []
        logger.debug("Query returned %d rows", len(rows))
        return pd.DataFrame(rows, columns=cols)

    def ping(self) -> bool:
        """Return ``True`` if the coordinator responds to ``SELECT 1``."""
        try:
            self.run_query("SELECT 1 AS alive")
            return True
        except Exception as exc:
            logger.warning("Trino ping failed: %s", exc)
            return False

    # ------------------------------------------------------------------
    # Context manager
    # ------------------------------------------------------------------
    def __enter__(self) -> "TrinoClient":
        _ = self.conn  # force early connection (fail fast)
        return self

    def __exit__(self, *exc: object) -> None:
        self.close()

    def __repr__(self) -> str:
        return (
            f"TrinoClient(host={self.host!r}, port={self.port}, "
            f"user={self.user!r}, catalog={self.catalog!r}, schema={self.schema!r}, "
            f"password={'*' * 4 if self.password else 'unset'}"
        )
