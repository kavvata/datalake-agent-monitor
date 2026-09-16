# Datalake Agent Monitor

Validates your Trino-backed datalake against the schema and naming standards
you declare in `standards.yaml`, and reports every discrepancy found.

**What it checks:**

| # | Category   | What                                                        |
|---|------------|-------------------------------------------------------------|
| 1 | `naming`   | Table and column names against your naming rules            |
| 2 | `schema`   | Declared schema exists in the Trino catalog                 |
| 3 | `table`    | Declared table exists in that schema                        |
| 4 | `column`   | Declared column exists; type matches; no undeclared extras  |
| 5 | `row` (PK) | No duplicate primary-key values                             |
| 6 | `row` (NULL) | No NULLs in declared non-nullable columns                  |

**Output fields on every discrepancy:**
`schema` · `table` · `column` · `row` · `reason` · `severity`

---

## Quick start

```bash
# 1. Create your virtual environment
uv venv && source .venv/bin/activate

# 2. Install dependencies
uv sync

# 3. Configure Trino connection
cp env.example .env
# edit .env — set TRINO_HOST, TRINO_PORT, TRINO_CATALOG, …

# 4. Declare your schemas & tables
vim standards.yaml

# 5. Run the audit
uv run datalake-agent-monitor audit

# Audit a single schema
uv run datalake-agent-monitor audit --schema raw

# Audit a single table
uv run datalake-agent-monitor audit -S raw -T customers

# JSON output (for CI pipelines)
uv run datalake-agent-monitor audit --json
```

**Exit codes:** `0` = clean · `1` = warnings · `2` = errors

### LLM data audit (pi)

`llm-audit` walks **every schema/table declared in `standards.yaml`**, slicing
each table into pages (Trino has no `OFFSET`, so it uses primary-key cursor
pagination — or `ROW_NUMBER` window slicing when no key is declared), hands
each page to a ``pi`` process in print mode (``pi -p --no-tools``) together
with a predefined audit prompt, and parses the model's strict-JSON findings
into `Discrepancy` objects (`category="llm"`). Pass `--schema` /
`--table` to scope a specific audit (they override the YAML sweep):

```bash
# everything declared in standards.yaml
datalake-agent-monitor llm-audit

# a specific table only (model via $PI_MODEL or --model)
datalake-agent-monitor llm-audit -S silver -T tbl_campus \
    --page-size 50 --max-pages 5 --model anthropic/claude-sonnet-4-5
```

The audit prompt itself can be overridden with the `LLM_AUDIT_PROMPT`
environment variable or `LLMAgent(prompt_template=...)`.

```python
from datalake_agent_monitor.trino_client import TrinoClient
from datalake_agent_monitor.engines.llm_agent import LLMAgent, PiClient

client   = TrinoClient()
client.connect()
agent    = LLMAgent(trino=client,
                    pi=PiClient(model="anthropic/claude-sonnet-4-5"),
                    page_size=50, max_pages=5)
findings = agent.audit_table_data(schema="silver", table="tbl_aluno")
```

---

## standards.yaml — your single source of truth

```yaml
version: "1"

connection:
  catalog: warehouse          # Trino catalog to audit

# Naming rules — applied to all table & column names in the catalog
naming:
  table:
    lowercase_only:    true
    no_spaces:         true
    max_length:        64
    required_prefix:   tbl    # table names must start with "tbl"
    max_terms:         5      # "tbl" + up to 4 terms
    reserved_blocklist: [select, insert, where, group, order, user, count]

  column:
    lowercase_only:  true
    no_spaces:       true
    max_length:      128
    max_terms:       5        # e.g. cd_assunto_atendimento
    nature_prefix:
      required: true
      length:   2             # 2-char Natureza do Dado mnemonic
      allowed:  [nm, nu, dt, ds, vl, id, cd, sg, dd, mm, aa, hr, dh, qt, tp, st]
      dtypes:
        nm: [VARCHAR, CHAR]   # allowed Trino base types per nature
        dt: [DATE]
        dh: [TIMESTAMP]
        id: [BOOLEAN]
        cd: [VARCHAR, CHAR, BIGINT, INTEGER, SMALLINT, TINYINT, DECIMAL]
        # … one entry per allowed nature (omit the block to disable the check)
    reserved_blocklist: [select, from, where, group, order, having, limit]

# Schemas and tables to audit
schemas:
  - name: raw
    tables:
      - name: customers
        expected_columns:
          customer_id: BIGINT
          first_name:  VARCHAR
          email:       VARCHAR
          created_at:  TIMESTAMP
        primary_key: [customer_id]
        not_null:    [customer_id, first_name, last_name]

      - name: orders
        expected_columns:
          order_id:    BIGINT
          customer_id: BIGINT
          amount:      DOUBLE
          order_date:  DATE
        primary_key: [order_id]
```

| Field            | Effect                                                        |
|------------------|---------------------------------------------------------------|
| `expected_columns` | Column must exist; base type must match (precision ignored)  |
| `primary_key`    | Triggers duplicate-key detection on those columns             |
| `not_null`       | Triggers NULL-row count on those columns                      |

> **Type matching** is base-type only: `VARCHAR(255)` matches `VARCHAR`,
> `DECIMAL(18,2)` matches `DECIMAL`. `BIGINT` does **not** match `INTEGER`.

---

## CLI commands

| Command         | Description                                  |
|-----------------|----------------------------------------------|
| `monitor audit` | Run the full standards audit                 |
| `monitor status`| Show Trino connection + schema/table counts  |
| `monitor query` | Run an ad-hoc Trino SQL query                |
| `monitor version`| Print version                                |

## Adding a new schema or table

Just add it to `standards.yaml`:

```yaml
  - name: staging
    tables:
      - name: customer_enriched
        expected_columns:
          customer_id: BIGINT
          segment:     VARCHAR
        primary_key: [customer_id]
```

Then re-run `monitor audit` — no code changes required.

## Project layout

```
src/datalake_agent_monitor/
├── __init__.py
├── main.py              # Typer CLI
├── trino_client.py      # Trino connection wrapper
├── engines/
│   ├── __init__.py
│   ├── llm_agent.py     # LLM data audit — spawns pi over paginated table data
│   └── standards_engine.py  # audit engine + Discrepancy model
└── reporters/
    ├── __init__.py
    └── console.py       # rich table + JSON output
```

## Python API

```python
from datalake_agent_monitor.trino_client import TrinoClient
from datalake_agent_monitor.engines.standards_engine import StandardsAgent, Discrepancy
from datalake_agent_monitor.reporters.console import ConsoleReporter

client   = TrinoClient()
client.connect()
agent    = StandardsAgent(trino=client, standards_path="standards.yaml",
                    reporter=ConsoleReporter())
findings = agent.audit()              # or audit(schema="raw") or audit(table="customers")

for d in findings:
    print(d.schema, d.table, d.column, d.row, d.reason, d.severity)
    # JSON-safe:  d.to_dict()
    # CSV-safe:   d.to_row()
```

## Environment variables

| Variable | Description |
|---|---|
| `TRINO_HOST` | Trino coordinator hostname (or IP) |
| `TRINO_PORT` | HTTP port (default 8080) |
| `TRINO_USER` | Auth user |
| `TRINO_CATALOG`| Default catalog |
| `TRINO_SCHEMA` | Default schema |
| `TRINO_TLS`    | Set to `true` for HTTPS |
| `PI_BIN`       | Path to the pi binary (default `pi`) — llm-audit |
| `PI_MODEL`     | pi `--model` pattern — llm-audit |
| `LLM_AUDIT_PROMPT` | Replace the predefined LLM audit prompt |
