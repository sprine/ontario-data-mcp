from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from contextlib import contextmanager, suppress
from datetime import datetime, timedelta, timezone
from typing import Any

import duckdb
import pandas as pd

logger = logging.getLogger("ontario_data.cache")

# Memory ceiling for user-supplied SQL (DuckDB size string, e.g. "2GB").
_QUERY_MEMORY_LIMIT = os.environ.get("ONTARIO_DATA_QUERY_MEMORY_LIMIT", "2GB")


class InvalidQueryError(Exception):
    """Raised for invalid or unsafe SQL queries."""


class QuerySyntaxError(InvalidQueryError):
    """Raised when user SQL cannot be parsed at all (as opposed to parsing
    fine and being refused)."""


def utc_timestamp(dt: datetime | None = None) -> datetime:
    """Return *dt* (default: now) as a naive datetime in UTC, for binding to
    the cache's TIMESTAMP columns.

    Every timestamp written to the cache must go through this. DuckDB binds a
    timezone-aware datetime as TIMESTAMPTZ and converts it to the *session's
    local* time when storing it in a plain TIMESTAMP column, while all readers
    (staleness.py) treat stored values as UTC — so on a machine outside UTC
    every staleness verdict was off by the UTC offset. A naive value is stored
    as-is. A naive *dt* argument is taken to be UTC already.
    """
    if dt is None:
        dt = datetime.now(timezone.utc)
    if dt.tzinfo is not None:
        dt = dt.astimezone(timezone.utc).replace(tzinfo=None)
    return dt


def quote_identifier(name: Any) -> str:
    """Quote a table or column name for interpolation into SQL.

    Doubles embedded double quotes, so a name can never close the identifier
    and start new SQL. Every identifier interpolated into a statement must go
    through this helper — never write ``f'"{name}"'`` by hand.
    """
    return '"' + str(name).replace('"', '""') + '"'


# Statement types user SQL may have. DuckDB's parser reports DESCRIBE, SHOW,
# SUMMARIZE and the read-only PRAGMA table functions (table_info,
# database_size, ...) as SELECT; a PRAGMA that changes a setting is SET or
# PRAGMA and is refused.
_READ_ONLY_TYPES = (duckdb.StatementType.SELECT, duckdb.StatementType.EXPLAIN)

_WORD_RE = re.compile(r"\w+")
_ANALYZE_WORDS = ("analyze", "analyse")


def _has_semicolons_outside_strings(sql: str) -> bool:
    """Report whether *sql* has a semicolon outside a single-quoted string.

    Uses SQL-standard '' (doubled single-quote) escaping, NOT backslash escaping.
    It does not understand comments, so _validate_sql() no longer relies on it:
    statement boundaries there come from DuckDB's own tokenizer.
    """
    in_string = False
    i = 0
    while i < len(sql):
        char = sql[i]
        if char == "'" and not in_string:
            in_string = True
        elif char == "'" and in_string:
            # SQL-standard escape: '' means a literal single quote
            if i + 1 < len(sql) and sql[i + 1] == "'":
                i += 1  # skip the second quote
            else:
                in_string = False
        elif char == ";" and not in_string:
            return True
        i += 1
    return False


def _tokens(sql: str) -> list[tuple[int, str]]:
    """Tokenize with DuckDB's lexer: [(position, lowercased text), ...].

    Comments are dropped and string literals are single tokens, so a ';' or a
    keyword inside either can never be mistaken for SQL. Only word tokens and
    one-character operators carry their real text; that is all the validator
    looks at.
    """
    out: list[tuple[int, str]] = []
    for pos, kind in duckdb.tokenize(sql):
        if kind == duckdb.token_type.string_const:
            text = "<string>"
        else:
            word = _WORD_RE.match(sql, pos)
            text = word.group(0).lower() if word else sql[pos:pos + 1]
        out.append((pos, text))
    return out


# Tables a query reads: the target of FROM or JOIN, either double-quoted (any
# name) or unquoted when it carries one of the cache's own prefixes.
_TABLE_REF_RE = re.compile(
    r'\b(?:FROM|JOIN)\s+(?:"((?:[^"]|"")+)"|((?:ds|geo)_\w+))',
    re.IGNORECASE,
)
# Names defined by the query itself: WITH name AS (...), name2 AS (...).
_CTE_NAME_RE = re.compile(
    r'(?:\bWITH\b|,)\s*(?:RECURSIVE\s+)?(?:"((?:[^"]|"")+)"|(\w+))\s*(?:\([^()]*\)\s*)?'
    r"AS\s*(?:(?:NOT\s+)?MATERIALIZED\s*)?\(",
    re.IGNORECASE,
)


def extract_table_names(sql: str) -> list[str]:
    """Names of the cached tables a query reads, in order of first appearance.

    Used for query warnings, data provenance and validation, which all need
    the same answer. Finds FROM and JOIN targets, double-quoted or unquoted
    ``ds_``/``geo_`` names (unquoted identifiers are case-insensitive in
    DuckDB, so those are lower-cased), and leaves out names the query defines
    itself as CTEs. A heuristic over the SQL text, not a parser: it is only
    used to look tables up, never to decide what may run.
    """
    def _name(quoted: str, bare: str) -> str:
        return quoted.replace('""', '"') if quoted else bare.lower()

    ctes = {_name(q, b) for q, b in _CTE_NAME_RE.findall(sql)}
    names = (_name(q, b) for q, b in _TABLE_REF_RE.findall(sql))
    return list(dict.fromkeys(n for n in names if n not in ctes))


def strip_trailing_semicolons(sql: str) -> str:
    """Drop a trailing ';' (and anything after it, which can only be more
    semicolons or comments once _validate_sql() has accepted the SQL)."""
    for pos, text in _tokens(sql):
        if text == ";":
            return sql[:pos]
    return sql


def _effective_statement_type(sql: str) -> duckdb.StatementType | None:
    """Type of the statement *sql* really runs, or None if it has none.

    A dynamic PIVOT (no IN list) is expanded by the parser into
    ``CREATE TYPE ...; SELECT ...`` wrapped, in some forms, in a transaction.
    Those helper statements are skipped so that PIVOT keeps working; the last
    remaining statement is the one the user wrote. Anything else in front of
    it means the SQL is not a plain query.
    """
    statements = [
        s for s in duckdb.extract_statements(sql)
        if s.type != duckdb.StatementType.TRANSACTION
    ]
    if not statements:
        return None
    if any(s.type != duckdb.StatementType.CREATE for s in statements[:-1]):
        return duckdb.StatementType.MULTI
    return statements[-1].type


def _explained_statement(sql: str, tokens: list[tuple[int, str]]) -> str:
    """Return the statement an EXPLAIN [ANALYZE] / EXPLAIN (options) wraps."""
    if len(tokens) > 1 and tokens[1][1] in _ANALYZE_WORDS:
        rest = tokens[2:]
    elif len(tokens) > 1 and tokens[1][1] == "(":
        depth = 0
        close = None
        for i, (_, text) in enumerate(tokens[1:], start=1):
            if text == "(":
                depth += 1
            elif text == ")":
                depth -= 1
                if depth == 0:
                    close = i
                    break
        after = tokens[close + 1:] if close is not None else []
        # "(...)" followed by more SQL is an option list; on its own it is a
        # parenthesised query.
        rest = after or tokens[1:]
    else:
        rest = tokens[1:]
    return sql[rest[0][0]:] if rest else ""


def _validate_sql(sql: str) -> None:
    """Validate that SQL is a single read-only statement.

    The decision is made on what DuckDB itself will parse and run — its
    tokenizer for statement boundaries and ``duckdb.extract_statements`` for
    the statement type — never on a cleaned-up copy of the text. (An earlier
    version stripped comments with a regex and looked at the first word, so
    ``SELECT '/*'; DROP TABLE t; SELECT '*/'`` and ``WITH ... DELETE`` passed.)

    Allowed: SELECT in all its spellings (WITH ... SELECT, FROM-first, VALUES,
    PIVOT, DESCRIBE, SHOW, SUMMARIZE, read-only PRAGMAs) and EXPLAIN.
    EXPLAIN ANALYZE executes the statement it explains, so that statement must
    itself be a SELECT. A single trailing semicolon is fine.

    Raises InvalidQueryError for anything else, and its subclass
    QuerySyntaxError for SQL that does not parse. No DuckDB exception escapes:
    validation must behave the same whatever the SQL says.
    """
    # DuckDB's C API stops reading at a NUL, so the text after it would be
    # validated by nobody. Not exploitable today, but there is no reason to
    # accept it.
    if "\x00" in sql:
        raise InvalidQueryError("SQL queries must not contain NUL characters.")

    try:
        tokens = _tokens(sql)
    except duckdb.Error as exc:
        raise QuerySyntaxError(f"SQL could not be parsed: {exc}") from exc

    # IMPORT DATABASE / PRAGMA import_database read '<dir>/schema.sql' while
    # the statement is being *parsed*, so they must be refused before
    # extract_statements sees them — otherwise validation itself could be
    # used to probe the filesystem.
    words = [text for _, text in tokens]
    if "import_database" in words or words[:1] == ["import"]:
        raise InvalidQueryError(
            "Only read-only queries are allowed. IMPORT DATABASE is not supported."
        )

    try:
        _check_statement(sql, tokens)
    except duckdb.Error as exc:
        raise QuerySyntaxError(f"SQL could not be parsed: {exc}") from exc


def _check_statement(sql: str, tokens: list[tuple[int, str]]) -> None:
    """The statement checks of _validate_sql (may raise duckdb.Error)."""
    # One statement only: after the first ';' nothing but more ';' may follow.
    seen_semicolon = False
    for _, text in tokens:
        if text == ";":
            seen_semicolon = True
        elif seen_semicolon:
            raise InvalidQueryError(
                "SQL queries must not contain semicolons outside string literals. "
                "Send one statement at a time."
            )
    tokens = [t for t in tokens if t[1] != ";"]

    statement_type = _effective_statement_type(sql)
    if statement_type not in _READ_ONLY_TYPES:
        first_word = tokens[0][1] if tokens else ""
        raise InvalidQueryError(
            f"Only read-only queries are allowed. "
            f"Got '{first_word}...'. Use SELECT, WITH, EXPLAIN, DESCRIBE, SHOW, or SUMMARIZE."
        )

    if statement_type == duckdb.StatementType.EXPLAIN and any(
        text in _ANALYZE_WORDS for _, text in tokens
    ):
        # Over-approximate: any ANALYZE word (even as an identifier) makes us
        # check the explained statement — "EXPLAIN (ANALYZE false) DELETE"
        # still deletes.
        inner = _explained_statement(strip_trailing_semicolons(sql), tokens)
        try:
            inner_type = _effective_statement_type(inner) if inner else None
        except duckdb.Error:
            inner_type = None
        if inner_type != duckdb.StatementType.SELECT:
            raise InvalidQueryError(
                "Only read-only queries are allowed. EXPLAIN ANALYZE executes "
                "the statement it explains, so it may only wrap a SELECT."
            )


class CacheManager:
    """DuckDB-backed cache and analytics engine for Ontario open data.

    Opens a short-lived connection per operation so multiple MCP server
    processes can share the same database file without lock contention.

    Within one process, connections are serialized by a lock (see
    _connection_lock): callers may use a CacheManager from several threads,
    but only one connection is open at a time.
    """

    def __init__(self, db_path: str | None = None):
        if db_path is None:
            cache_dir = os.path.expanduser(
                os.environ.get("ONTARIO_DATA_CACHE_DIR", "~/.cache/ontario-data")
            )
            os.makedirs(cache_dir, exist_ok=True)
            db_path = os.path.join(cache_dir, "ontario_data.duckdb")
        self.db_path = db_path
        self._extensions: list[str] = []
        self._has_spatial = False

    # Connections to the same file share one DuckDB instance inside a process,
    # and the sandbox settings below (external access, memory limit, locked
    # configuration) apply to that whole instance, not to one connection. Tools
    # run cache work in worker threads, so without this lock a sandboxed query
    # would cripple a concurrent store_resource ("Table with name df does not
    # exist") and two sandboxed queries would trip over each other's locked
    # configuration. Every connection is therefore opened and closed under one
    # process-wide lock: connections never overlap, and the instance is torn
    # down (settings and all) when each one closes. Re-entrant so a method may
    # open a second connection on the thread that already holds one.
    _connection_lock = threading.RLock()

    @contextmanager
    def _open(self, *, load_extensions: bool = True):
        with CacheManager._connection_lock:
            conn = duckdb.connect(self.db_path)
            try:
                if load_extensions:
                    for ext in self._extensions:
                        conn.execute(f"LOAD {ext}")
                yield conn
            finally:
                conn.close()

    @contextmanager
    def _connect_raw(self):
        with self._open(load_extensions=False) as conn:
            yield conn

    @contextmanager
    def _connect(self):
        with self._open() as conn:
            yield conn

    @contextmanager
    def _connect_sandboxed(self):
        """Like _connect but disables file/network access for user-supplied SQL.

        Prevents read_csv('/etc/passwd'), httpfs, etc. — defense in depth
        on top of _validate_sql().

        The settings are instance-wide; _connection_lock guarantees no other
        connection in this process is open while they are in force.
        """
        with self._open() as conn:
            conn.execute("SET enable_external_access = false")
            conn.execute(f"SET memory_limit = '{_QUERY_MEMORY_LIMIT}'")
            # Freeze settings so user SQL (e.g. PRAGMA memory_limit) can't
            # undo the sandbox for the lifetime of this connection.
            conn.execute("SET lock_configuration = true")
            yield conn

    def _with_retry(self, fn, max_attempts=3):
        """Retry with linear backoff (100ms, 200ms, 300ms) when another
        process holds the DuckDB file lock."""
        for attempt in range(max_attempts):
            try:
                with self._connect() as conn:
                    return fn(conn)
            except duckdb.IOException:
                if attempt == max_attempts - 1:
                    raise
                time.sleep(0.1 * (attempt + 1))

    def initialize(self):
        """Set up schema and extensions. Must be called once before any
        other operations — typically during server lifespan startup."""
        with self._connect_raw() as conn:
            conn.execute("""
                CREATE TABLE IF NOT EXISTS _cache_metadata (
                    resource_id VARCHAR PRIMARY KEY,
                    dataset_id VARCHAR,
                    table_name VARCHAR,
                    downloaded_at TIMESTAMP,
                    row_count INTEGER,
                    size_bytes BIGINT,
                    source_url VARCHAR,
                    expires_at TIMESTAMP
                )
            """)
            # Migration: add type_warnings column if missing
            with suppress(duckdb.CatalogException):  # column already exists
                conn.execute("ALTER TABLE _cache_metadata ADD COLUMN type_warnings JSON")
            # Dataset metadata is keyed by portal as well as ID: two portals can
            # use the same dataset slug. Caches made before the portal column
            # existed are dropped rather than migrated; entries only live for
            # a day (DATASET_METADATA_MAX_AGE) and are re-fetched on demand.
            old_columns = {
                row[0]
                for row in conn.execute(
                    "SELECT column_name FROM information_schema.columns "
                    "WHERE table_name = '_dataset_metadata'"
                ).fetchall()
            }
            if old_columns and "portal" not in old_columns:
                conn.execute("DROP TABLE _dataset_metadata")
            conn.execute("""
                CREATE TABLE IF NOT EXISTS _dataset_metadata (
                    portal VARCHAR NOT NULL,
                    dataset_id VARCHAR NOT NULL,
                    metadata JSON,
                    cached_at TIMESTAMP,
                    PRIMARY KEY (portal, dataset_id)
                )
            """)
            # httpfs is intentionally excluded: it enables reading arbitrary
            # local/remote files via SQL (e.g. read_csv('file:///etc/passwd')),
            # which is a security risk in a user-facing query tool.
            if self._load_extension(conn, "json"):
                self._extensions.append("json")

            # Spatial extension — track availability
            self._has_spatial = self._load_extension(conn, "spatial")
            if self._has_spatial:
                self._extensions.append("spatial")
            else:
                logger.info("DuckDB spatial extension not available")

    @staticmethod
    def _install_extension(conn: duckdb.DuckDBPyConnection, name: str) -> None:
        """Download a DuckDB extension (needs network access)."""
        conn.execute(f"INSTALL {name}")

    @classmethod
    def _load_extension(cls, conn: duckdb.DuckDBPyConnection, name: str) -> bool:
        """Load an extension, installing it first only if it is missing.

        Trying LOAD first keeps start-up offline-friendly: built-in and
        already-installed extensions never trigger a download attempt.
        """
        try:
            conn.execute(f"LOAD {name}")
            return True
        except duckdb.Error:
            pass
        try:
            cls._install_extension(conn, name)
            conn.execute(f"LOAD {name}")
            return True
        except duckdb.Error:
            return False

    @property
    def has_spatial_extension(self) -> bool:
        return self._has_spatial

    # Patterns (DuckDB/RE2 syntax) for values that may be cast to DOUBLE.
    _PLAIN_NUMBER_RE = r"-?\d+\.?\d*([eE][+-]?\d+)?"
    # Thousands separators: the first group is 1-3 digits and does not start
    # with 0 ("1,234", not "0,123" — that is no thousands format and may well
    # be a decimal comma).
    _COMMA_NUMBER_RE = r"-?[1-9]\d{0,2}(,\d{3})+(\.\d+)?"
    _ZERO_COMMA_RE = r"-?0\d{0,2}(,\d{3})+(\.\d+)?"
    # "00123", "-007", "0,123": an identifier, code or ambiguous format, not a
    # plain quantity. "0.5" is fine.
    _LEADING_ZERO_RE = r"^-?0[\d,]"
    # A DOUBLE holds 15 significant decimal digits exactly. An integer part
    # longer than that (a 20-digit ID) would lose its low digits. Long
    # *fractions* are left alone: they are float noise, not identity.
    _MAX_INTEGER_DIGITS = 15
    _LONG_INTEGER_RE = r"^-?0*(\d,?){" + str(_MAX_INTEGER_DIGITS + 1) + ",}"
    # A column this numeric that still cannot be cast is worth telling the
    # user about; below it, it is simply a text column.
    _MOSTLY_NUMERIC = 0.8

    @classmethod
    def _detect_numeric_varchars(cls, conn, table_name: str) -> list[dict]:
        """Decide, for each VARCHAR column, whether it can be cast to DOUBLE
        without losing anything.

        A column is cast only when *every* non-null, non-blank value in the
        whole column is a number (plain, scientific or with thousands
        separators) that survives the trip to DOUBLE: DuckDB can cast it to a
        finite value, it has no significant leading zero, and its integer
        part has at most 15 digits. One "<5", "n/a" or "*" keeps the column
        as text: casting would turn those markers into NULL, "00123" into
        123.0 and a 20-digit ID into a rounded float. (An earlier version
        sampled 100 values and cast at 80% numeric.)

        Returns one dict per column that was looked at seriously:
        ``{"column", "action": "cast_to_double" | "kept_as_text", "reason"}``
        plus ``"has_commas"`` for columns to cast. Ordinary text columns are
        not listed.
        """
        table = quote_identifier(table_name)
        columns = conn.execute(f"DESCRIBE {table}").fetchall()
        decisions: list[dict] = []
        for col in columns:
            col_name, col_type = col[0], str(col[1])
            if "VARCHAR" not in col_type.upper():
                continue
            ident = quote_identifier(col_name)
            values = f"(SELECT trim({ident}) AS v FROM {table} WHERE {ident} IS NOT NULL)"
            as_double = "TRY_CAST(replace(v, ',', '') AS DOUBLE)"
            nonblank, plain, comma, zero_comma, leading_zero, too_long, uncastable = conn.execute(
                f"""SELECT
                        count(*) FILTER (WHERE v <> ''),
                        count(*) FILTER (WHERE regexp_full_match(v, ?)),
                        count(*) FILTER (WHERE regexp_full_match(v, ?)),
                        count(*) FILTER (WHERE regexp_full_match(v, ?)),
                        count(*) FILTER (WHERE regexp_matches(v, ?)),
                        count(*) FILTER (WHERE regexp_matches(v, ?)),
                        count(*) FILTER (WHERE v <> ''
                            AND ({as_double} IS NULL OR isinf({as_double})))
                    FROM {values}""",
                [
                    cls._PLAIN_NUMBER_RE, cls._COMMA_NUMBER_RE, cls._ZERO_COMMA_RE,
                    cls._LEADING_ZERO_RE, cls._LONG_INTEGER_RE,
                ],
            ).fetchone()
            if not nonblank:
                continue
            numeric = plain + comma
            looks_numeric = numeric + zero_comma

            def examples(where: str, params: list, values: str = values) -> str:
                rows = conn.execute(
                    f"SELECT DISTINCT v FROM {values} WHERE v <> '' AND {where} LIMIT 3", params
                ).fetchall()
                return ", ".join(repr(str(r[0])[:30]) for r in rows) or "?"

            if looks_numeric == nonblank and not (leading_zero or too_long or uncastable):
                reason = f"all {nonblank:,} non-blank values are numeric"
                if comma:
                    reason += " (thousands separators removed)"
                decisions.append({
                    "column": col_name,
                    "action": "cast_to_double",
                    "reason": reason,
                    "has_commas": comma > 0,
                })
                continue

            if looks_numeric == nonblank and leading_zero:
                reason = (
                    f"{leading_zero:,} of {nonblank:,} values start with a zero "
                    f"(e.g. {examples('regexp_matches(v, ?)', [cls._LEADING_ZERO_RE])}): "
                    f"codes with leading zeros, or a decimal comma; kept as text to preserve them"
                )
            elif looks_numeric == nonblank and too_long:
                reason = (
                    f"{too_long:,} of {nonblank:,} values have more than "
                    f"{cls._MAX_INTEGER_DIGITS} digits "
                    f"(e.g. {examples('regexp_matches(v, ?)', [cls._LONG_INTEGER_RE])}); "
                    f"a DOUBLE cannot hold them exactly, kept as text. "
                    f"Cast to HUGEINT or DECIMAL in queries if needed"
                )
            elif looks_numeric == nonblank:
                reason = (
                    f"{uncastable:,} of {nonblank:,} values are outside the DOUBLE range "
                    f"(e.g. {examples(f'({as_double} IS NULL OR isinf({as_double}))', [])}); "
                    f"kept as text"
                )
            elif looks_numeric / nonblank > cls._MOSTLY_NUMERIC:
                bad = nonblank - looks_numeric
                not_numeric = " AND ".join(["NOT regexp_full_match(v, ?)"] * 3)
                sample = examples(
                    not_numeric,
                    [cls._PLAIN_NUMBER_RE, cls._COMMA_NUMBER_RE, cls._ZERO_COMMA_RE],
                )
                reason = (
                    f"{bad:,} of {nonblank:,} values are not numeric "
                    f"(e.g. {sample}); kept as text so they are not lost. "
                    f"Use TRY_CAST(col AS DOUBLE) in queries"
                )
            else:
                continue
            decisions.append({"column": col_name, "action": "kept_as_text", "reason": reason})
        return decisions

    def store_resource(
        self,
        resource_id: str,
        dataset_id: str,
        table_name: str,
        df: pd.DataFrame,
        source_url: str,
    ) -> list[dict[str, str]]:
        """Upsert: drops the previous table for this resource_id (if any)
        before creating the new one, so re-downloads are safe. An orphaned
        table of the same name (no metadata row) is replaced; a table that
        belongs to a different resource is not.

        Text columns that are entirely numeric are cast to DOUBLE (see
        _detect_numeric_varchars). Returns the type decisions — which columns
        were cast and which numeric-looking ones were left as text, each with
        a reason — and records the same list in _cache_metadata.type_warnings.
        """
        if len(df.columns) == 0:
            raise ValueError(
                f"Cannot cache resource '{resource_id}': DataFrame has no columns"
            )

        # Normalize column names without mutating the caller's DataFrame.
        # Headers are not always strings (a spreadsheet column titled 2020
        # arrives as an int), so stringify before stripping.
        df = df.rename(columns=lambda c: str(c).strip())

        def _do(conn):
            conn.execute("BEGIN")
            try:
                # Drop existing table if re-caching
                old = conn.execute(
                    "SELECT table_name FROM _cache_metadata WHERE resource_id = ?",
                    [resource_id],
                ).fetchone()
                if old:
                    conn.execute(f"DROP TABLE IF EXISTS {quote_identifier(old[0])}")
                    conn.execute(
                        "DELETE FROM _cache_metadata WHERE resource_id = ?", [resource_id]
                    )

                # The name may still belong to another resource (table names
                # embed only the first 8 characters of the resource ID).
                # Replacing that table would corrupt the other entry, so refuse.
                owner = conn.execute(
                    "SELECT resource_id FROM _cache_metadata WHERE table_name = ?",
                    [table_name],
                ).fetchone()
                if owner:
                    raise ValueError(
                        f"Cannot cache resource '{resource_id}': table '{table_name}' "
                        f"already holds resource '{owner[0]}'. Remove that resource first."
                    )

                # Create table from DataFrame. OR REPLACE: a table left behind
                # without a metadata row (interrupted run, older version) is
                # an orphan nobody can refresh or remove through the cache;
                # plain CREATE TABLE would fail on it forever.
                conn.execute(
                    f"CREATE OR REPLACE TABLE {quote_identifier(table_name)} AS SELECT * FROM df"
                )

                # Cast text columns that are numeric through and through.
                type_notes: list[dict[str, str]] = []
                for decision in self._detect_numeric_varchars(conn, table_name):
                    note = {k: decision[k] for k in ("column", "action", "reason")}
                    if decision["action"] == "cast_to_double":
                        c = quote_identifier(decision["column"])
                        value = f"trim({c})"
                        if decision["has_commas"]:
                            value = f"replace({value}, ',', '')"
                        try:
                            conn.execute(
                                f"ALTER TABLE {quote_identifier(table_name)} ALTER {c} "
                                f"TYPE DOUBLE USING TRY_CAST({value} AS DOUBLE)"
                            )
                        except Exception as exc:
                            logger.debug(
                                "Failed to auto-cast column %s in %s",
                                decision["column"], table_name, exc_info=True,
                            )
                            note = {
                                "column": decision["column"],
                                "action": "kept_as_text",
                                "reason": f"cast to DOUBLE failed: {exc}",
                            }
                    type_notes.append(note)

                # Record metadata
                now = utc_timestamp()
                size_row = conn.execute(
                    "SELECT estimated_size FROM duckdb_tables() WHERE table_name = ?",
                    [table_name],
                ).fetchone()
                size = size_row[0] if size_row else 0
                conn.execute(
                    """INSERT INTO _cache_metadata
                       (resource_id, dataset_id, table_name, downloaded_at,
                        row_count, size_bytes, source_url, type_warnings)
                       VALUES (?, ?, ?, ?, ?, ?, ?, ?)""",
                    [
                        resource_id, dataset_id, table_name, now, len(df), int(size),
                        source_url, json.dumps(type_notes) if type_notes else None,
                    ],
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            return type_notes

        return self._with_retry(_do)

    def is_cached(self, resource_id: str) -> bool:
        with self._connect() as conn:
            result = conn.execute(
                "SELECT 1 FROM _cache_metadata WHERE resource_id = ?", [resource_id]
            ).fetchone()
            return result is not None

    def get_table_name(self, resource_id: str) -> str | None:
        with self._connect() as conn:
            result = conn.execute(
                "SELECT table_name FROM _cache_metadata WHERE resource_id = ?", [resource_id]
            ).fetchone()
            return result[0] if result else None

    def is_cached_table(self, table_name: str) -> bool:
        """True if *table_name* is a table this cache created for a resource.

        Use it to vet a table name that comes from outside (e.g. a resource
        URI) before it gets anywhere near SQL: internal tables such as
        _cache_metadata and anything not recorded in the metadata are refused.
        """
        with self._connect() as conn:
            result = conn.execute(
                "SELECT 1 FROM _cache_metadata WHERE table_name = ?", [table_name]
            ).fetchone()
            return result is not None

    def list_cached(self) -> list[dict[str, Any]]:
        with self._connect() as conn:
            rows = conn.execute(
                "SELECT resource_id, dataset_id, table_name, downloaded_at, row_count, size_bytes, source_url "
                "FROM _cache_metadata ORDER BY downloaded_at DESC"
            ).fetchall()
            return [
                {
                    "resource_id": r[0],
                    "dataset_id": r[1],
                    "table_name": r[2],
                    "downloaded_at": str(r[3]),
                    "row_count": r[4],
                    "size_bytes": r[5],
                    "source_url": r[6],
                }
                for r in rows
            ]

    def remove_resource(self, resource_id: str) -> bool:
        """Drop a cached resource's table and metadata.

        Returns False when the resource was not cached (nothing removed).
        """
        def _do(conn):
            conn.execute("BEGIN")
            try:
                result = conn.execute(
                    "SELECT table_name FROM _cache_metadata WHERE resource_id = ?",
                    [resource_id],
                ).fetchone()
                if result:
                    conn.execute(f"DROP TABLE IF EXISTS {quote_identifier(result[0])}")
                conn.execute(
                    "DELETE FROM _cache_metadata WHERE resource_id = ?", [resource_id]
                )
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise
            return result is not None

        return self._with_retry(_do)

    def remove_all(self):
        def _do(conn):
            conn.execute("BEGIN")
            try:
                rows = conn.execute(
                    "SELECT table_name FROM _cache_metadata"
                ).fetchall()
                for row in rows:
                    conn.execute(f"DROP TABLE IF EXISTS {quote_identifier(row[0])}")
                conn.execute("DELETE FROM _cache_metadata")
                conn.execute("COMMIT")
            except Exception:
                conn.execute("ROLLBACK")
                raise

        self._with_retry(_do)

    def get_stats(self) -> dict[str, Any]:
        with self._connect() as conn:
            result = conn.execute(
                "SELECT count(*), coalesce(sum(row_count), 0), coalesce(sum(size_bytes), 0) "
                "FROM _cache_metadata"
            ).fetchone()
            return {
                "table_count": result[0],
                "total_rows": result[1],
                "total_size_bytes": result[2],
                "db_path": self.db_path,
            }

    def query(self, sql: str) -> list[dict[str, Any]]:
        """Run a validated read-only SQL query against the cache.

        Validates that *sql* is a safe, read-only statement before executing.
        Use this for user- or LLM-supplied SQL (e.g. the query_cached tool).
        For programmatically-built SQL from trusted internal code, use
        execute_sql() or execute_sql_dict() instead.
        """
        rows, _ = self.query_with_meta(sql)
        return rows

    def count_rows(self, sql: str) -> int:
        """Number of rows a validated read-only query returns.

        Runs through the same sandboxed, timed path as the query itself
        (query_with_meta), so counting cannot outlive QUERY_TIMEOUT or reach
        outside the cache. Raises InvalidQueryError / duckdb.Error when the
        statement cannot be counted (e.g. DESCRIBE) or the count times out.
        """
        # Newlines keep a trailing "-- comment" from swallowing the ")".
        inner = strip_trailing_semicolons(sql)
        rows, _ = self.query_with_meta(f"SELECT COUNT(*) AS n FROM (\n{inner}\n)")
        return int(rows[0]["n"])

    # Timeout (seconds) for user-supplied SQL executed via query/query_with_meta.
    QUERY_TIMEOUT = 30

    def query_with_meta(
        self, sql: str, max_rows: int | None = None
    ) -> tuple[list[dict[str, Any]], list[dict[str, str]]]:
        """Like query() but also returns column metadata.

        Returns (rows, fields) where fields is a list of
        {"name": col_name, "type": duckdb_type_name} dicts.

        If max_rows is set, fetches at most max_rows + 1 rows (so the
        caller can detect truncation) instead of materializing the full
        result set.

        User-supplied SQL is subject to a QUERY_TIMEOUT second timeout
        to prevent runaway queries (e.g. accidental cross joins).
        """
        _validate_sql(sql)
        with self._connect_sandboxed() as conn:
            timer = threading.Timer(self.QUERY_TIMEOUT, conn.interrupt)
            timer.start()
            try:
                result = conn.execute(sql)
                description = result.description
                columns = [desc[0] for desc in description]
                type_names = [str(desc[1]) for desc in description]
                raw_rows = result.fetchmany(max_rows + 1) if max_rows is not None else result.fetchall()
            except duckdb.InterruptException:
                raise InvalidQueryError(
                    f"Query exceeded {self.QUERY_TIMEOUT}s timeout. "
                    f"Simplify the query or add filters to reduce the result set."
                ) from None
            finally:
                timer.cancel()
            rows = [dict(zip(columns, row, strict=False)) for row in raw_rows]
            fields = [{"name": col, "type": typ} for col, typ in zip(columns, type_names, strict=False)]
            return rows, fields

    def update_expires_at(self, resource_id: str, expires_at: datetime):
        """Set when a cached resource goes stale. Aware datetimes are
        converted to UTC; naive ones are taken as UTC."""
        expires_at = utc_timestamp(expires_at)

        def _do(conn):
            conn.execute(
                "UPDATE _cache_metadata SET expires_at = ? WHERE resource_id = ?",
                [expires_at, resource_id],
            )

        self._with_retry(_do)

    def store_dataset_metadata(self, dataset_id: str, metadata: dict[str, Any], *, portal: str):
        """Cache a dataset's metadata under (portal, dataset_id)."""
        def _do(conn):
            now = utc_timestamp()
            conn.execute(
                """INSERT OR REPLACE INTO _dataset_metadata (portal, dataset_id, metadata, cached_at)
                   VALUES (?, ?, ?, ?)""",
                [portal, dataset_id, json.dumps(metadata), now],
            )

        self._with_retry(_do)

    def get_dataset_metadata(
        self, dataset_id: str, max_age: timedelta | None = None, *, portal: str | None,
    ) -> dict[str, Any] | None:
        """Cached metadata for a dataset, or None.

        *portal* picks the portal's entry. With ``portal=None`` (a bare ID
        whose portal is not known yet) an entry is returned only when exactly
        one portal has that ID cached, so another portal's dataset with the
        same slug is never served in its place.

        With *max_age*, an entry cached longer ago than that (or with no
        cached_at at all) counts as missing, so the caller fetches it again.
        """
        with self._connect() as conn:
            if portal is None:
                rows = conn.execute(
                    "SELECT metadata, cached_at FROM _dataset_metadata WHERE dataset_id = ? LIMIT 2",
                    [dataset_id],
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT metadata, cached_at FROM _dataset_metadata "
                    "WHERE portal = ? AND dataset_id = ?",
                    [portal, dataset_id],
                ).fetchall()
        if len(rows) != 1:
            return None
        metadata, cached_at = rows[0]
        # cached_at is naive UTC (see utc_timestamp).
        if max_age is not None and (cached_at is None or utc_timestamp() - cached_at > max_age):
            return None
        return json.loads(metadata)

    def execute_sql(self, sql: str, params=None) -> list[tuple]:
        """Execute SQL without validation and return raw tuples.

        For internal/programmatic use only (e.g. quality checks, spatial
        queries). Use query() for user-supplied SQL, which validates
        read-only safety first.
        """
        with self._connect() as conn:
            result = conn.execute(sql, params or [])
            return result.fetchall()

    def execute_sql_dict(self, sql: str, params=None) -> list[dict[str, Any]]:
        """Execute SQL without validation and return dicts with column names.

        For internal/programmatic use only. See execute_sql() for details.
        """
        with self._connect() as conn:
            result = conn.execute(sql, params or [])
            columns = [desc[0] for desc in result.description]
            rows = result.fetchall()
            return [dict(zip(columns, row, strict=False)) for row in rows]

    def get_tables_metadata(self, table_names: list[str]) -> list[dict[str, Any]]:
        """Look up cache metadata by table name(s)."""
        if not table_names:
            return []
        with self._connect() as conn:
            placeholders = ", ".join("?" for _ in table_names)
            rows = conn.execute(
                f"SELECT resource_id, dataset_id, table_name, downloaded_at, "
                f"row_count, expires_at "
                f"FROM _cache_metadata WHERE table_name IN ({placeholders})",
                table_names,
            ).fetchall()
            cols = ["resource_id", "dataset_id", "table_name", "downloaded_at",
                    "row_count", "expires_at"]
            return [dict(zip(cols, row, strict=False)) for row in rows]

    def get_resource_meta(self, resource_id: str) -> dict[str, Any] | None:
        with self._connect() as conn:
            row = conn.execute(
                "SELECT resource_id, dataset_id, table_name, downloaded_at, "
                "row_count, size_bytes, source_url, expires_at, type_warnings "
                "FROM _cache_metadata WHERE resource_id = ?",
                [resource_id],
            ).fetchone()
            if row is None:
                return None
            cols = [
                "resource_id", "dataset_id", "table_name", "downloaded_at",
                "row_count", "size_bytes", "source_url", "expires_at", "type_warnings",
            ]
            meta = dict(zip(cols, row, strict=False))
            # Parse JSON type_warnings
            if meta["type_warnings"]:
                meta["type_warnings"] = json.loads(meta["type_warnings"])
            return meta
