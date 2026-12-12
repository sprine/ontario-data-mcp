# Changelog

All notable changes to this project will be documented in this file.

## [Unreleased]

Code-review fixes. Tool names and parameters are unchanged; a few responses
carry new fields or wording, listed under "Changed".

### Upgrade notes
- **Timestamps:** cache timestamps are now always written as UTC. Rows cached
  earlier on a machine whose time zone is not UTC keep their shifted
  timestamps (off by the UTC offset) until the resource is refreshed with
  `refresh_cache`.
- **Geospatial tables:** `geo_` tables loaded before this release keep the
  coordinates of their source CRS; reload them (`load_geodata` with
  `force_refresh=True`, or `refresh_cache`) to get longitude/latitude.
- **Numeric columns:** tables cached earlier keep the column types they were
  given then, including values lost to the old auto-cast; refresh to re-apply
  the stricter rules.
- **Dataset metadata cache:** on first start the cached dataset metadata is
  cleared once, because it is now keyed by portal. It holds copies of portal
  metadata that are re-fetched on demand; downloaded tables are not touched.
- **Private-network downloads:** resources hosted on localhost or a private
  network are now refused. Set `ONTARIO_DATA_ALLOW_PRIVATE_HOSTS=1` if you
  rely on one, such as a local portal mirror.

### Security
- `query_cached` SQL validation rewritten on DuckDB's own tokenizer and
  statement parser: exactly one read-only statement is allowed. Closes
  multi-statement injection through comment markers inside strings,
  `EXPLAIN ANALYZE` of writes, and `WITH … INSERT/UPDATE/DELETE`. Validation
  only ever raises `InvalidQueryError` and never touches the filesystem
- `ontario://schema/{table_name}` accepts only tables the cache recorded and
  quotes the name; identifiers are quoted through one shared helper everywhere
- `load_geodata` refuses zip archives that would extract to more than 4× the
  download cap or hold more than 1,000 members
- Downloads are limited to `http` and `https` URLs, and to public addresses:
  a resource URL or redirect pointing at localhost, a private range or a
  link-local address (such as a cloud metadata service) is refused
- The row count for truncated `query_cached` results runs in the sandboxed
  connection with the query timeout (it ran unsandboxed and untimed)

### Fixed
- `check_freshness` no longer crashes on timestamps without a UTC offset, and
  matches update frequencies regardless of case and whitespace
- `search_datasets` with an empty query returns a message instead of crashing
- `get_resource_schema` returns structured output for ArcGIS resources, also
  for un-prefixed IDs, instead of failing output validation
- Auto-cast of text columns to DOUBLE no longer destroys data: a column is
  cast only when every value converts, and never when values have leading
  zeros, more than 15 integer digits, or a form like `0,123`. Markers such as
  `<5`, `n/a`, `*` keep the column as text
- Integer and quote-containing column names no longer break downloads,
  `profile_data` or the numeric detection
- A table left behind without a metadata row no longer blocks re-download; a
  table owned by another resource is never overwritten
- `validate_result` tolerance follows the precision of the claimed number, so
  "45.2%" no longer matches `0.1`
- `query_cached` shows its Source/staleness line again (it was dropped by a
  swallowed naive/aware datetime error); cache timestamps are written as
  naive UTC
- `.xls` resources can be read (`xlrd` added)
- Python 3.10 works again (`PortalType` no longer needs `StrEnum`)
- ArcGIS Hub search pagination no longer repeats the last item of the
  previous page
- Datastore downloads that hit the 500,000-row cap are flagged as truncated
  instead of only logged; a response without `total` is paged to the end
- `refresh_cache` (tool and CLI) rebuilds `geo_` tables with the geospatial
  loader instead of failing or replacing them with a tabular download
- `load_geodata` reprojects to EPSG:4326 so `spatial_query` distances and
  bounding boxes are correct; it warns when the source declares no CRS
- Transient portal errors are recognised from the exception type and HTTP
  status, not by searching the message for "500", "429" or "connect"
- A portal that fails without an error message (for example a read timeout)
  is reported as skipped instead of being treated as a success, which crashed
  `search_datasets`
- CKAN filter values containing spaces or Solr syntax are quoted
- CKAN 4xx responses keep the portal's own error message (`CKANError`, with
  the HTTP status)
- `spatial_query` validates coordinates, bounding box and operation before
  checking for the spatial extension
- Concurrent cache use within the process is serialized, so the query
  sandbox's instance-wide settings cannot leak into another connection
- `validate_result` no longer reports "data is stable". It reports each
  table's download time and age; a claim that matches stale or untracked data
  is UNVERIFIABLE rather than PASS
- The CKAN rate limiter spaces out concurrent calls instead of releasing them
  in one burst
- `get_dataset_info` always stores the metadata it fetched; the
  `ontario://dataset/{id}` resource re-fetches copies older than 24 hours
- `list_organizations`, `list_topics` and `list_geo_datasets` name the
  portals they had to skip
- `cache list --json` prints `[]` for an empty cache
- Dataset metadata is cached per portal, so two portals that use the same
  dataset slug no longer serve each other's metadata
- Query warnings, provenance and validation also recognise `JOIN`ed tables
  and unquoted `ds_`/`geo_` names, and ignore CTE names
- Server shutdown closes portal and HTTP clients even after an error
- `cache_manage(action="remove")` reports `not_cached` when there was nothing
  to remove

### Changed
- `search_datasets` with `organization`, `resource_format` or
  `update_frequency` skips ArcGIS Hub portals (they cannot filter) and says
  so; `list_geo_datasets` searches CKAN portals only and says so
- `download_resource` adds `type_conversions` (which columns were cast or
  kept as text, and why) and, for truncated downloads, a leading warning and
  status `downloaded_truncated`; `refresh_cache` rows use the same columns
  for successes and errors
- `load_geodata` adds `original_crs`
- `download_resource` names the sheets of a multi-sheet Excel workbook that
  were not loaded (`excel_sheets`); only the first sheet becomes the table
- Downloads follow at most 10 redirects (was 20)
- Truncated `query_cached` results say "of at least N rows" when the exact
  total could not be counted in time
- DuckDB queries, file parsing and `validate_result` run in worker threads,
  so a slow query no longer blocks other requests
- ArcGIS Hub search and metadata calls retry 429/5xx and network errors like
  the download call, and honour `ONTARIO_DATA_TIMEOUT`
- DuckDB extensions are loaded before any install attempt, so start-up no
  longer waits on a download when offline
- Removed the advice to avoid `=` on values containing semicolons; it has not
  applied since the validator became token-based

### Added
- CI: ruff and pytest on Python 3.10–3.13 for every push and pull request
- ruff configuration and dev dependency; the tree is lint-clean
- Python 3.13 classifier
- `ONTARIO_DATA_ALLOW_PRIVATE_HOSTS` setting
- README explains why `download_resource` and `load_geodata` stay annotated
  read-only although they write the local cache

### Tests
- Offline suite grew from 271 to 707 tests and runs in under 30 seconds
  (previously over two minutes, with three failures when offline)

## [0.2.2] - 2026-03-19

### Added
- Waterloo, Kitchener, and Region of Waterloo open data portals
- Dependabot configuration for automated dependency updates
- Design rationale comments across all tool modules

### Fixed
- Zip Slip path-traversal vulnerability and memory doubling in `store_resource`
- Transient errors now surfaced distinctly in `unwrap_first_match`
- Ready-to-use SQL included in `download_resource` already-cached hint
- Ignored ArcGIS filters now logged; removed dead code and unused params
- `update_expires_at` and `load_geodata` store offloaded to thread pool
- Hardened DuckDB queries and cache operations (5 P1 fixes)
- Guarded `response.json()` in CKAN and ArcGIS clients
- Haversine formula for `within_radius` spatial queries
- Skipped metadata write in `get_dataset_info` when already cached
- Lazy imports for CLI — skip full server load on cache commands
- Hardened cache, ArcGIS client, and removed httpfs exploit

### Removed
- 4 dead `CKANClient` methods and unused `json` import

## [0.2.1] - 2026-03-15

### Added
- Structured output (`outputSchema` + `ToolResult`) for `get_resource_schema` and `query_cached`
- Scientific notation column detection and auto-cast to DOUBLE in `store_resource`
- Whitespace stripping from column names at store time

### Changed
- `store_resource` offloaded to thread pool to unblock the event loop during downloads
- DuckDB bumped to >=1.5.0 for geometry type, non-blocking checkpoints, and `read_duckdb()`
- Fixed ArcGIS org dataset count; removed dead code in `query_cached`

### Fixed
- MCP wire-format error handling in `query_cached` (SEP-1303)
- Fall back to latin-1 when a CSV contains non-UTF-8 bytes (e.g. accented characters in older Ontario government data)

## [0.2.0] - 2026-03-10

### Added

- **`validate_result` tool** for claim-to-data backtrace verification — re-executes SQL and checks numeric/term claims against actual query results.
- **Auto-cast numeric VARCHAR columns** to DOUBLE at download time (including comma-formatted numbers like "1,234,567").
- **`ontario://schema/{table_name}` MCP Resource** for pre-loaded column types.
- Column types, row truncation, SQL echo, and heuristic warnings in `query_cached` output.
- Data provenance (source table, resource ID, download time) in `query_cached` results.
- Numeric stats for VARCHAR columns flagged as numeric in `profile_data`.
- Carousel prev/next navigation buttons and dot indicators on landing page.
- Refreshed landing page examples with real Ontario data.
- Permanent live smoke tests for Ontario, Toronto, and Ottawa portals.
- Deterministic doc-accuracy tests to catch README/site drift.

### Changed

- Wire all tools to markdown formatters, drop raw JSON responses.
- Enrich tool descriptions with workflow sequencing and accuracy guidance.
- Parameterize spatial queries and add coordinate validation.
- Document `validate_result` in README tool tables and site landing page.
- Consolidate duplicated code per plan-review: deduplicate, simplify, delete dead code.

### Fixed

- **Security:** fix SQL injection bypasses and exception crash.
- Fix Ottawa 404s on dataset lookup and `list_topics` output overflow.
- Fix prefixed IDs breaking `require_cached` lookups and dataset metadata cache.
- Fix CLI cache refresh hardcoded to Ontario portal.
- Fix CLI refresh crash for CKAN portals (missing `http_client` arg).
- Fix `sql_query` raising raw `KeyError` for invalid portal.
- Fix `fetchall()` full materialization and empty URL download crashes.
- Fix timeout exception catches and replace bare `except`/`pass` with `logger.debug`.
- Fix `cache_manage` description: remove false "refresh" action.
- Fix 3 tautological test assertions that always passed.

## [0.1.7] - 2026-02-20

### Added

- **Multi-portal support**: federated search across Ontario, Toronto, and Ottawa portals by default. All discovery and data tools fan out across portals unless narrowed with `portal=`.
- **Ottawa ArcGIS Hub**: full portal support via new `ArcGISHubClient` with search, metadata, and download capabilities.
- **`__main__.py`**: run the server with `python -m ontario_data`.
- Per-resource `size_bytes` and `size_mb` in `cache_info` output.
- Licence attribution for all three portals in README and site.

### Changed

- Upgrade to `fastmcp>=3.0.0` (breaking change from 2.x — tools accessed via `get_tool()` API).
- Migrate from private `_lifespan_result` to `ctx.lifespan_context` (FastMCP 3.0 pattern).
- Remove `active_portal` session state — portals are now selected per-call or fan out to all.
- Extract portal resolution helpers to `utils.py`, eliminating ~10x duplicated resolve blocks across tools.
- Centralize geo table naming in `utils.make_geo_table_name`.
- Consolidate cache refresh into single `refresh_cache` method.
- Rewrite tool docstrings to explain "why" rather than restating signatures.
- Rewrite README for multi-portal support.
- Enrich `pyproject.toml`: add `license`, `authors`, `keywords`, `project.urls`, full classifiers.
- Updated project description to reflect multi-portal support.

### Fixed

- Fix `pyproject.toml` structure: move `dependencies` out of `[project.urls]` where it was misplaced, breaking builds.
- Fix zero tools visible to MCP hosts via `fastmcp run`.
- Fix GeoJSON download storing raw geometry and pagination infinite loop.
- Fix prompts and resources that were hardcoded to Ontario portal.
- Fix stale tool references, counts, and patterns across docs, skills, and site.
- Remove stray `coverage` from runtime dependencies.

### Removed

- Remove redundant `search_by_location` and `get_popular_datasets` tools.
- Remove duplicate `FREQUENCY_DAYS` refs and unused `is_stale`.

## [0.1.6] - 2026-02-18

### Added

- Cache CLI for inspecting and managing local DuckDB data (`ontario-data-cache`).
- MCP tool annotations for auto-approve support.
- Claude skills and `/release` command.

### Changed

- Use short-lived DuckDB connections to avoid lock contention.
- Improved tool prompts and fixed semicolon handling to prevent common LLM pitfalls.
- Set `requires-python = ">=3.10"`.
- Site redesign: semantic HTML, keyboard-accessible tool cards, carousel extracted to JSON with JS renderer.

## [0.1.5] - 2026-02-17

### Fixed

- Pin `fastmcp>=2.14.5` to match lifespan state API used since 0.1.4.

### Changed

- Updated site copy and ticker animation.

## [0.1.4] - 2026-02-17

### Fixed

- FastMCP 2.14.5 compatibility: replaced removed `ctx.lifespan_context` with `ctx.fastmcp._lifespan_result`.

## [0.1.3] - 2026-02-17

### Changed

- Single-source version from `pyproject.toml`.
- GitHub Pages deploy workflow.
- Site renamed.

### Fixed

- Pages workflow: add `contents:read` for private repo checkout.

## [0.1.2] - 2026-02-16

### Changed

- Improved documentation with commands in `how_to.md`.
- Isolated tests so they don't conflict with a running server instance.

## [0.1.1] - 2026-02-16

### Changed

- Consolidated tools from 34 to 24 with standardized error handling.
- Added SQL validation with prefix check and semicolon rejection.
- Added utils, file logging, CKAN retry logic, and staleness detection.
- Context-aware prompts, SQL guide resource, and unit tests.

### Added

- MIT license.

## [0.1.0] - 2026-02-15

### Added

- Initial release.
- Async CKAN API client with pagination and error handling.
- DuckDB cache manager with metadata tracking.
- 24 tools: discovery, metadata, retrieval, querying, quality, and geospatial.
- MCP prompts and resources for guided workflows.
- Marketing site with examples, tool cards, and tabbed install section.
