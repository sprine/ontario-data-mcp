# Review checklist (December 2026)

Working list for the code-review fixes. One commit per item (or a tight group),
each with a regression test unless marked *no test*.

Status boxes: `[ ]` open, `[x]` implemented (append the short commit hash),
`[-]` deferred (append the reason). The Validator column is filled in separately.

Ground rules for every item:

- Fix the root cause; no skipped/xfail tests, no weakened assertions.
- Tests must run offline (no live portal calls, no DuckDB extension installs).
- Keep the existing style of the surrounding module; keep public tool names and
  parameters backwards compatible unless the item says otherwise.
- `uv run pytest -q` and `uv run ruff check .` are run before every commit
  (ruff only has to be clean from T4 onward, but must never get worse).

## Phase 1 — Security and crashing tools

- [x] done (21a3e93, f9f7d77) — **S1 — `query_cached` validator bypass** (`cache.py` `_validate_sql`).
  Comment stripping happens on a copy while the original SQL executes, so
  `SELECT '/*'; DROP TABLE "t"; SELECT '*/'` runs three statements. Also
  `EXPLAIN ANALYZE DELETE …` and `WITH … INSERT/UPDATE/DELETE` mutate data.
  Fix: validate with `duckdb.extract_statements(sql)` — exactly one statement,
  statement type in an allow-list (SELECT, EXPLAIN, and the read-only
  DESCRIBE/SHOW/SUMMARIZE/PRAGMA forms that work today), and reject
  `EXPLAIN ANALYZE` unless the explained statement is a SELECT. A CTE followed
  by INSERT/UPDATE/DELETE must be rejected. Semicolons inside string literals
  and a single trailing semicolon must keep working.
  Accept: the three reproductions raise `InvalidQueryError` and leave data
  intact; existing `tests/test_sql_safety.py` still passes.
- [x] done (682a2d4) — **S2 — SQL injection via `ontario://schema/{table_name}`** (`resources.py`).
  Table name is interpolated unescaped on the unsandboxed connection.
  Fix: only accept a name that exists in `_cache_metadata` (add a small
  `CacheManager` helper if needed) and quote identifiers through one shared
  helper that doubles `"`.
  Accept: `_cache_metadata"; DROP TABLE "x"; --` returns the "not found" JSON
  and drops nothing.
- [x] done (802f157) — **S3 — Unbounded zip extraction in `load_geodata`** (`tools/geospatial.py`).
  Fix: before extracting, sum `ZipInfo.file_size` and refuse above a cap tied
  to `MAX_DOWNLOAD_BYTES` (and a sane member-count cap). Keep the existing
  path-traversal check.
- [x] done (5a64bf2) — **S4 — Download URL scheme check** (`utils.py` `fetch_bounded`).
  Fix: refuse anything but `http`/`https` with a clear error. (Host
  allow-listing is out of scope — portals legitimately link to third-party
  hosts.)
- [x] done (3503dd0) — **B1 — `check_freshness` crashes on timezone-less timestamps**
  (`tools/quality.py`). Treat naive timestamps as UTC. Also normalise the
  frequency lookup the same way `compute_expires_at` does (lower/strip).
- [x] done (cc682e6) — **B2 — `search_datasets` with an empty query crashes**
  (`tools/discovery.py`): `md_response("…", is_error=True)` passes a positional
  argument to a kwargs-only function. Return a plain friendly message.
- [x] done (6741473, af9b80c) — **B3 — `get_resource_schema` on an ArcGIS ID crashes** (`tools/metadata.py`):
  returns a bare string from a tool with an output schema. Return a
  `ToolResult` with structured content that satisfies the schema.
  While here: an un-prefixed ID that resolves to an ArcGIS portal must take the
  same path instead of falling into CKAN-only calls.

## Phase 2 — Cache correctness and data integrity

- [x] done (8633079, ea2a902) — **B4 — Auto-cast to DOUBLE silently destroys data** (`cache.py`
  `_detect_numeric_varchars` / `store_resource`). `"<5"`, `"n/a"`, `"*"` become
  NULL; `"00123"` becomes `123.0`.
  Fix: only cast a column when *every* non-null, non-blank value in the whole
  column casts cleanly (check with a `TRY_CAST … IS NULL` count over the full
  column, not a 100-row sample), and never cast when any value has a
  significant leading zero (`^-?0\d`). Record what was cast and what was left
  as text with a reason in the existing `type_warnings` JSON column, and
  surface it in the `download_resource` response.
- [x] done (8b2b2b0) — **B5 — Non-string and quote-containing column names** (`cache.py`,
  `tools/quality.py`). `df.rename(columns=str.strip)` raises on integer
  headers (e.g. `2020`); `"` in a column name breaks
  `_detect_numeric_varchars` and `profile_data`.
  Fix: stringify then strip column names; use the shared identifier-quoting
  helper from S2 everywhere an identifier is interpolated.
- [x] done (8f1d564) — **B6 — Orphaned table blocks re-download forever** (`cache.py`
  `store_resource`). If the table exists without a metadata row,
  `CREATE TABLE` fails. Use `CREATE OR REPLACE TABLE`.
- [x] done (b6f831a) — **B7 — `validate_result` passes false claims** (`validate_results.py`
  `_lookup_number`). `abs_tol=0.5` lets "45.2%" match `0.1`.
  Fix: tolerance derived from the precision of the claimed number (half a unit
  in its last stated decimal place) combined with the existing 0.5% relative
  tolerance; percentages keep the N and N/100 lookup with the tolerance scaled
  accordingly.
  Accept: "45.2%" vs `0.1` and "0.55" vs `0.1` do not pass; "45.2%" vs
  `0.4519` and vs `45.2` still pass; existing tests pass or are corrected only
  where they encoded the lax behaviour (call each such change out).
- [x] done (a5a6ed0, 4248347, c757b58) — **B8 — Staleness line in `query_cached` is silently dropped**
  (`tools/querying.py`). Aware `now` compared with DuckDB's naive `expires_at`
  raises `TypeError`, which is swallowed. Treat naive as UTC (reuse
  `staleness.py` logic rather than duplicating it).
- [x] done (1219d09) — **B9 — `.xls` accepted but `xlrd` is not a dependency** (`pyproject.toml`).
  Add `xlrd>=2.0.1` and refresh `uv.lock`. If the lock cannot be refreshed
  offline, say so and leave the item `[-]` with the reason.
- [x] done (2a4f262) — **B10 — `StrEnum` needs Python 3.11 but `requires-python = ">=3.10"`**
  (`portals.py`). Keep 3.10 support: `class PortalType(str, Enum)` with a
  `__str__` returning the value. *Test:* string behaviour unchanged.

## Phase 3 — Portal behaviour (not verifiable live from this sandbox)

Implement from the code and public API documentation; tests use mocked HTTP.
Say plainly in the commit message that the behaviour was not confirmed live.

- [x] done (7edf947) — **U1 — ArcGIS portals ignore filters.** `search_datasets` with
  `organization`/`resource_format`/`update_frequency` and `list_geo_datasets`
  mix unfiltered ArcGIS results with filtered CKAN ones.
  Fix: when CKAN-style filters are set, skip ArcGIS portals and report them as
  skipped with the reason "filters not supported"; `list_geo_datasets` only
  queries CKAN portals and says so.
- [x] done (863b01c) — **U2 — ArcGIS pagination off by one** (`arcgis_client.py`). OGC Records
  `startindex` is 1-based; pass `start + 1`.
- [x] done (8bf244e) — **U3 — Datastore download silently truncated** (`ckan_client.py`
  `datastore_search_all`, `tools/retrieval.py`). The 500,000-row cap only
  logs; a response without `total` stops after one page.
  Fix: return a `truncated` flag; when `total` is missing keep paging until a
  short page; `download_resource`/`refresh_cache` state truncation prominently
  in their response.
- [x] done (9977e24) — **U4 — `refresh_cache` breaks `geo_` tables** (`tools/retrieval.py`).
  Fix: factor the fetch+parse part of `load_geodata` into a reusable function
  and have `refresh_cache` (tool and CLI) route `geo_` tables through it.
- [x] done (dc046e9) — **U5 — `load_geodata` never reprojects** (`tools/geospatial.py`).
  `spatial_query` assumes lon/lat. Reproject to EPSG:4326 when a CRS is known
  and differs; record the original CRS in the response; warn when CRS is
  unknown.
- [x] done (d650ea2, ae9ccc9) — **U6 — Transient-error detection by substring** (`utils.py`).
  `"500"`/`"429"`/`"connect"` are searched in text that contains the URL and
  ID. Fix: classify from the exception type and HTTP status in `fan_out`
  (carry a structured flag alongside the message) instead of string matching.
- [x] done (b158e93) — **U7 — CKAN `fq` values unquoted** (`ckan_client.py`). Quote values that
  contain whitespace or Solr special characters; leave already-quoted values
  and simple tokens alone.
- [x] done (50627f3) — **U8 — CKAN error bodies are lost** (`ckan_client.py` `_request`).
  On a non-retryable 4xx, read the CKAN JSON error message and raise
  `CKANError` with it (keep the status code in the text).

## Phase 4 — Tests, tooling and improvements

- [x] done (509a468) — **T1 — `spatial_query` validates inputs after the extension check**, so
  three tests fail offline. Validate coordinates/bbox/operation first.
- [x] done (4ac6def) — **T2 — Test suite takes ~130 s.** Find the cause (suspected real retry
  sleeps and extension installs) and fix it in the tests/fixtures.
  Accept: suite runs in well under 30 s offline with no failures.
- [x] done (bd30685, a7fecfe) — **T3 — No CI.** Add `.github/workflows/tests.yml`: ruff + pytest on
  Python 3.10–3.13 via uv, on push and pull request.
- [x] done (591955f) — **T4 — 80 ruff errors, no config.** Add a `[tool.ruff]` section and a
  `ruff` dev dependency; fix the findings (no blanket ignores beyond what the
  intentional `E402` tool-registration imports need).
- [x] done (aec076d, 1ee73ec) — **I1 — Blocking calls on the event loop.** Move DuckDB queries, pandas /
  geopandas parsing and `validate()` in async tools to `asyncio.to_thread`.
- [x] done (ee3c1d0) — **I3 — Truncation row count re-runs the query unsandboxed with no
  timeout.** Run it through the sandboxed, timed path.
- [x] done (2959846) — **I4 — `_check_data_stability` is misleading.** It can only detect a
  refresh during the validation call itself. Report the table's download time
  and staleness instead of claiming "data is stable"; a stale or missing table
  makes the verdict unverifiable rather than passing.
- [x] done (7daf458) — **I5 — Rate limiting and retries.** Make the CKAN rate limiter safe under
  concurrent calls (lock); give ArcGIS search/show the same retry policy as the
  Downloads call and honour `ONTARIO_DATA_TIMEOUT`.
- [x] done (3fb86a8) — **I6 — Dataset metadata cache never refreshes.** `get_dataset_info`
  always stores the metadata it just fetched; the `ontario://dataset/…`
  resource treats cached entries older than 24 h as missing.
- [x] done (322cb48, 1dca7be) — **I7 — Portal errors silently dropped** in `list_organizations`,
  `list_topics`, `list_geo_datasets`. Report skipped portals like
  `search_datasets` does.
- [x] done (7f184f3) — **I8 — Small items.**
  - `cache list --json` prints `[]` when empty.
  - Table detection for warnings/provenance also matches `JOIN` and unquoted
    `ds_`/`geo_` names (share one regex between `querying.py` and
    `validate_results.py`).
  - Remove the stale "semicolons break query_cached" guidance.
  - `try/finally` around client cleanup in the server lifespan.
  - `cache_manage(action="remove")` reports when the resource was not cached.
- [x] done (382a6d3) — **D1 — CHANGELOG.** Add an "Unreleased" section summarising the above.
  No version bump.

## Owner decisions (Dec 12)

- [x] decided: keep (477b993) — **I2 — `download_resource`/`load_geodata` are annotated
  read-only but write the local cache.** Kept read-only so clients that
  auto-approve read-only tools don't prompt on every download; the README and
  docstrings now say so.
- [x] done (0dac299) — **Metadata cache keyed without the portal.** Dataset
  metadata is keyed by (portal, dataset_id); old caches are dropped on start.
- [x] done (0ce9a17) — **Only the first Excel sheet is read.** Still the first
  sheet only; the response names the sheets that were not loaded.
- [x] done (88ccee6) — **Host allow-listing for downloads.** No allow-list;
  local and private-network addresses are refused, redirects included, with
  `ONTARIO_DATA_ALLOW_PRIVATE_HOSTS=1` as the escape hatch.

ALL PHASES COMPLETE
